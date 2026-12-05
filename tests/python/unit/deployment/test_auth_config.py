"""Authentication settings and file mounts in packaged deployments."""

from support import ROOT
from support.installer import InstallerFixture


class AuthConfigTests(InstallerFixture):
    def test_fresh_local_only_placeholder_is_readable_by_the_container(self):
        self.install()
        auth = self.installation / 'auth.toml'
        self.assertEqual(auth.read_bytes(), b'')
        self.assertEqual(auth.stat().st_mode & 0o777, 0o644)

    def test_refresh_repairs_an_older_empty_placeholder(self):
        self.install()
        auth = self.installation / 'auth.toml'
        for operation in (self.install, self.update):
            with self.subTest(operation=operation.__name__):
                auth.chmod(0o600)
                operation()
                self.assertEqual(auth.read_bytes(), b'')
                self.assertEqual(auth.stat().st_mode & 0o777, 0o644)

    def test_refresh_preserves_populated_provider_file_permissions(self):
        self.install()
        auth = self.installation / 'auth.toml'
        contents = '# Operator provider configuration must remain private.\n'
        auth.write_text(contents)
        auth.chmod(0o600)
        for operation in (self.install, self.update):
            with self.subTest(operation=operation.__name__):
                operation()
                self.assertEqual(auth.read_text(), contents)
                self.assertEqual(auth.stat().st_mode & 0o777, 0o600)

    def test_empty_external_configuration_permissions_are_not_changed(self):
        auth = self.root / 'external-auth.toml'
        auth.touch(mode=0o600)
        self.install('--auth-config', str(auth))
        self.update()
        self.assertEqual(auth.stat().st_mode & 0o777, 0o600)

    def test_reinstall_and_update_retain_browser_settings_verbatim(self):
        self.install()
        settings = [
            """HUBUUM_AUTH_BROWSER='{"origin":"https://api.example","return_targets":[]}'""",
            'HUBUUM_AUTH_RUNTIME_ALLOW_PRIVATE_TARGETS=true',
            'HUBUUM_AUTH_RUNTIME_LOCKED_PROVIDERS=staff,partners',
            'AUTH_BROWSER_ORIGIN=https://api.example',
            'AUTH_BFF_RETURN_TARGET_ID=operator-frontend',
        ]
        env = self.installation / '.env'
        with env.open('a') as output:
            output.write('\n'.join(settings) + '\n')
        for operation in (self.install, self.update):
            with self.subTest(operation=operation.__name__):
                operation()
                lines = env.read_text().splitlines()
                for setting in settings:
                    self.assertEqual(lines.count(setting), 1, setting.partition('=')[0])

    def test_generated_compose_passes_optional_settings_to_their_consumers(self):
        self.install()
        compose = (self.installation / 'compose.yml').read_text()
        api = compose.split('  hubuum-api: &hubuum-api', 1)[1].split('\n  hubuum-api-standby:', 1)[0]
        web = compose.split('  hubuum-web: &hubuum-web', 1)[1].split('\n  hubuum-web-standby:', 1)[0]
        dev = (ROOT / 'docker-compose.yml').read_text().split('  hubuum-migrate:', 1)[0]
        for key in ('HUBUUM_AUTH_BROWSER', 'HUBUUM_AUTH_RUNTIME_ALLOW_PRIVATE_TARGETS',
                    'HUBUUM_AUTH_RUNTIME_LOCKED_PROVIDERS'):
            self.assertIn(f'\n      {key}:\n', api)
            self.assertIn(f'\n      {key}:\n', dev)
            self.assertNotIn(key, web)
        for key in ('AUTH_BROWSER_ORIGIN', 'AUTH_BFF_RETURN_TARGET_ID'):
            self.assertIn(f'\n      {key}:\n', web)
            self.assertNotIn(key, api)
