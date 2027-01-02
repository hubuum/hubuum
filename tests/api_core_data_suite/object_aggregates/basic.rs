use super::*;

#[rstest::rstest]
#[case("name", 5)]
#[case("description", 3)]
#[case("collection_id", 1)]
#[case("created_at", 0)]
#[case("updated_at", 0)]
#[tokio::test]
async fn groups_each_allow_listed_scalar_field(
    #[future(awt)] test_context: TestContext,
    #[case] field: &str,
    #[case] expected_groups: usize,
) {
    let fixture = fixture(&test_context, &format!("scalar {field}")).await;
    let page = aggregate_rows(
        &test_context,
        &fixture,
        &test_context.admin_token,
        &format!("group_by={field}"),
    )
    .await;

    assert_eq!(summed_count(&page.rows), fixture.objects.len() as i64);
    if expected_groups > 0 {
        assert_eq!(page.rows.len(), expected_groups);
    }
    assert!(page.rows.iter().all(|row| {
        row["dimensions"][0]["field"] == field && row["dimensions"][0]["state"] == "value"
    }));
    assert_eq!(
        page.total_count.unwrap().parse::<usize>().unwrap(),
        page.rows.len()
    );

    fixture.cleanup().await.unwrap();
}

#[rstest::rstest]
#[case("collections")]
#[case("collection_id")]
#[tokio::test]
async fn collection_filter_aliases_apply_before_grouping(
    #[future(awt)] test_context: TestContext,
    #[case] filter: &str,
) {
    let fixture = fixture(&test_context, &format!("{filter} filter alias")).await;
    let page = aggregate_rows(
        &test_context,
        &fixture,
        &test_context.admin_token,
        &format!("{filter}=2147483647&group_by=name"),
    )
    .await;

    assert!(page.rows.is_empty());
    assert_eq!(page.total_count.as_deref(), Some("0"));

    fixture.cleanup().await.unwrap();
}

#[rstest::rstest]
#[tokio::test]
async fn nested_json_groups_preserve_json_types(#[future(awt)] test_context: TestContext) {
    let fixture = fixture(&test_context, "json types").await;
    let page = aggregate_rows(
        &test_context,
        &fixture,
        &test_context.admin_token,
        "group_by=json_data.typed",
    )
    .await;
    let values = page
        .rows
        .iter()
        .map(|row| &row["dimensions"][0]["value"])
        .collect::<Vec<_>>();

    assert!(values.iter().any(|value| value.is_string()));
    assert!(values.iter().any(|value| value.is_number()));
    assert!(values.iter().any(|value| value.is_boolean()));
    assert!(values.iter().any(|value| value.is_array()));
    assert!(values.iter().any(|value| value.is_object()));

    fixture.cleanup().await.unwrap();
}

#[rstest::rstest]
#[tokio::test]
async fn json_null_and_missing_path_are_distinct_buckets(#[future(awt)] test_context: TestContext) {
    let fixture = fixture(&test_context, "json states").await;
    let page = aggregate_rows(
        &test_context,
        &fixture,
        &test_context.admin_token,
        "group_by=json_data.nullable",
    )
    .await;
    let count_for = |state: &str| {
        page.rows
            .iter()
            .find(|row| row["dimensions"][0]["state"] == state)
            .map(|row| row["object_count"].as_i64().unwrap())
    };

    assert_eq!(count_for("value"), Some(1));
    assert_eq!(count_for("null"), Some(1));
    assert_eq!(count_for("missing"), Some(3));
    assert!(page.rows.iter().all(|row| {
        row["dimensions"][0]["state"] == "value" || row["dimensions"][0].get("value").is_none()
    }));

    fixture.cleanup().await.unwrap();
}

#[rstest::rstest]
#[tokio::test]
async fn filters_apply_before_multidimensional_grouping(#[future(awt)] test_context: TestContext) {
    let fixture = fixture(&test_context, "multidimensional filters").await;
    let page = aggregate_rows(
        &test_context,
        &fixture,
        &test_context.admin_token,
        "json_data__equals=status=active&group_by=description&group_by=json_data.location,country",
    )
    .await;

    assert_eq!(page.rows.len(), 3);
    assert_eq!(summed_count(&page.rows), 4);
    assert!(
        page.rows
            .iter()
            .all(|row| row["dimensions"].as_array().unwrap().len() == 2)
    );
    assert!(page.rows.iter().any(|row| row["object_count"] == 2));

    fixture.cleanup().await.unwrap();
}

#[rstest::rstest]
#[case("sum", serde_json::json!(30.5))]
#[case("average", serde_json::json!(15.25))]
#[case("min", serde_json::json!(10))]
#[case("max", serde_json::json!(20.5))]
#[tokio::test]
async fn global_numeric_measures_report_values_and_coverage(
    #[future(awt)] test_context: TestContext,
    #[case] operation: &str,
    #[case] expected: serde_json::Value,
) {
    let fixture = fixture(&test_context, &format!("global {operation} measure")).await;
    let page = aggregate_rows(
        &test_context,
        &fixture,
        &test_context.admin_token,
        &format!("aggregate={operation}:json_data.amount"),
    )
    .await;

    assert_eq!(page.total_count.as_deref(), Some("1"));
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0]["dimensions"], serde_json::json!([]));
    assert_eq!(page.rows[0]["object_count"], 5);
    assert_eq!(page.rows[0]["measures"][0]["field"], "json_data.amount");
    assert_eq!(page.rows[0]["measures"][0]["operation"], operation);
    assert_eq!(page.rows[0]["measures"][0]["state"], "value");
    assert_eq!(page.rows[0]["measures"][0]["value_count"], 2);
    assert_eq!(page.rows[0]["measures"][0]["skipped_count"], 3);
    assert_eq!(page.rows[0]["measures"][0]["value"], expected);

    fixture.cleanup().await.unwrap();
}

#[rstest::rstest]
#[tokio::test]
async fn grouped_measures_keep_empty_buckets_explicit(#[future(awt)] test_context: TestContext) {
    let fixture = fixture(&test_context, "grouped numeric measures").await;
    let page = aggregate_rows(
        &test_context,
        &fixture,
        &test_context.admin_token,
        "group_by=description&aggregate=sum:json_data.amount",
    )
    .await;
    let row_for = |description: &str| {
        page.rows
            .iter()
            .find(|row| row["dimensions"][0]["value"] == description)
            .unwrap()
    };

    assert_eq!(row_for("alpha")["measures"][0]["value"], 30.5);
    assert_eq!(row_for("alpha")["measures"][0]["value_count"], 2);
    assert_eq!(row_for("beta")["measures"][0]["state"], "empty");
    assert!(row_for("beta")["measures"][0].get("value").is_none());
    assert_eq!(row_for("beta")["measures"][0]["skipped_count"], 2);
    assert_eq!(row_for("gamma")["measures"][0]["skipped_count"], 1);

    fixture.cleanup().await.unwrap();
}

#[rstest::rstest]
#[case::exactly_at_capacity(10_000, true, StatusCode::OK)]
#[case::one_more_source(10_001, true, StatusCode::PAYLOAD_TOO_LARGE)]
#[case::other_owner_hidden(10_001, false, StatusCode::OK)]
#[tokio::test]
async fn aggregate_source_capacity_precedes_item_filters_and_exact_total(
    #[future(awt)] test_context: TestContext,
    #[case] candidates: i32,
    #[case] can_read_other_owner: bool,
    #[case] status: StatusCode,
) {
    use diesel::sql_types::Integer;
    use hubuum_storage_postgres::{
        PostgresStorageError, diesel_async_prelude::RunQueryDsl, with_connection,
    };

    let fixture = fixture(&test_context, "aggregate source capacity").await;
    let owner = test_context
        .collection_fixture("independent source owner")
        .await;
    let group = grant_normal_user_read_access(&test_context, &fixture).await;
    if can_read_other_owner {
        for permission in [Permissions::ReadCollection, Permissions::ReadObject] {
            owner
                .collection
                .grant_one(
                    &test_context.pool,
                    GroupID::new(group.id).unwrap(),
                    permission,
                )
                .await
                .unwrap();
        }
    }
    let extra = candidates - i32::try_from(fixture.objects.len()).unwrap();
    with_connection(&test_context.pool, async |connection| {
        diesel::sql_query(
            "INSERT INTO hubuumobject (name, description, collection_id, hubuum_class_id, data)
             SELECT 'source-' || $2::integer || '-' || n, 'capacity fixture', $1, $2, '{}'::jsonb
             FROM generate_series(1, $3) AS n",
        )
        .bind::<Integer, _>(owner.collection_id())
        .bind::<Integer, _>(fixture.class_id())
        .bind::<Integer, _>(extra)
        .execute(connection)
        .await
        .map_err(PostgresStorageError::from)
    })
    .await
    .unwrap();

    let response = get_request(
        &test_context.pool, &test_context.normal_token,
        &format!("/api/v1/classes/{}/object-aggregates?group_by=name&name=absent&limit=1&include_total=true", fixture.class_id()),
    ).await;
    let response = assert_response_status(response, status).await;
    let body: serde_json::Value = test::read_body_json(response).await;
    fixture.cleanup().await.unwrap();
    owner.cleanup().await.unwrap();
    group
        .delete_without_events(&test_context.pool)
        .await
        .unwrap();

    if status == StatusCode::OK {
        assert_eq!(body, serde_json::json!([]));
    } else {
        assert_eq!(body["reason"], "api_capacity_candidates");
        assert_eq!(body["retryable"], false);
    }
}
