//! The untrusted renderer can request a row by ordinal and append output.
//! Only the supervisor has file handles. Every frame and the total output
//! are checked against the job's limits before the supervisor performs I/O.
use super::{MAX_SPOOL_ROW_BYTES, SpoolFile, TemplateRows};
use std::io::{self, Read, Write};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{ChildStdin, ChildStdout};

pub(crate) const START: u8 = 1;
const ROW: u8 = b'R';
const OUTPUT: u8 = b'W';
pub(crate) const FINISH: u8 = b'F';
const CHUNK: usize = 64 * 1024;

pub(super) fn request_row(ordinal: u64) -> io::Result<serde_json::Value> {
    let mut output = io::stdout().lock();
    output.write_all(&[ROW])?;
    output.write_all(&ordinal.to_be_bytes())?;
    output.flush()?;
    let mut input = io::stdin().lock();
    let mut len = [0; 4];
    input.read_exact(&mut len)?;
    let size = u32::from_be_bytes(len) as usize;
    if size > MAX_SPOOL_ROW_BYTES {
        return Err(io::Error::other("oversized spool row"));
    }
    let mut data = vec![0; size];
    input.read_exact(&mut data)?;
    serde_json::from_slice(&data).map_err(io::Error::other)
}

pub(crate) struct Output;
impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let size = bytes.len().min(CHUNK);
        if size == 0 {
            return Ok(0);
        }
        let mut output = io::stdout().lock();
        output.write_all(&[OUTPUT])?;
        output.write_all(&(size as u32).to_be_bytes())?;
        output.write_all(&bytes[..size])?;
        Ok(size)
    }
    fn flush(&mut self) -> io::Result<()> {
        io::stdout().flush()
    }
}

pub(crate) async fn exchange(
    mut input: ChildStdin,
    mut output: ChildStdout,
    request: &str,
    rows: &Arc<TemplateRows>,
    file: &SpoolFile,
    mut remaining: usize,
    response_limit: usize,
) -> io::Result<Vec<u8>> {
    input.write_u8(START).await?;
    input.write_u32(request.len() as u32).await?;
    input.write_all(request.as_bytes()).await?;
    let mut writer = tokio::fs::File::from_std(file.as_file().try_clone()?);
    let mut buffer = vec![0; CHUNK];
    loop {
        match output.read_u8().await? {
            ROW => {
                let ordinal = output.read_u64().await?;
                let rows = rows.clone();
                let data = tokio::task::spawn_blocking(move || rows.encoded_row(ordinal)).await??;
                input.write_u32(data.len() as u32).await?;
                input.write_all(&data).await?;
            }
            OUTPUT => {
                let size = output.read_u32().await? as usize;
                if size == 0 || size > remaining || size > CHUNK {
                    return Err(io::Error::other("invalid template output extent"));
                }
                output.read_exact(&mut buffer[..size]).await?;
                writer.write_all(&buffer[..size]).await?;
                remaining -= size;
            }
            FINISH => break,
            _ => return Err(io::Error::other("invalid spool frame")),
        }
    }
    drop(input);
    writer.flush().await?;
    let mut bytes = Vec::new();
    output
        .take(response_limit as u64 + 1)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() > response_limit {
        return Err(io::Error::other("template response budget exceeded"));
    }
    Ok(bytes)
}
