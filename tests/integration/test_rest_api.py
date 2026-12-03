"""Basic behaviour of the REST API in dbimport.server.rest_server."""

import importlib
import logging
import subprocess
import sys
from collections.abc import Iterator
from datetime import datetime, timedelta
from types import ModuleType

import pytest
import sqlalchemy as sa
from fastapi.testclient import TestClient
from sqlalchemy.orm import sessionmaker

from dbimport.common import constants
from dbimport.config_db import engine as config_engine
from dbimport.server.data_models import ImportTableDetailsWrite
from tests.clock import STORED_NOW
from tests.configdb import insert_row

USERNAME = "tester"
PASSWORD = "secret"
NOT_LATIN1 = "\u4e2d"
ADMIN_KEYS = [
    "restserver_admin_user",
    "restserver_authentication_method",
    "restserver_token_ttl",
]


@pytest.fixture
def rest_server(clean_config_db: None) -> ModuleType:
    # Imported here, not at module level: dbimport.server.rest_server connects to the
    # configuration database when it is imported. Reloaded for every later
    # test, because its module-level objects keep the DBImport singletons
    # that are closed after each test.
    module = sys.modules.get("dbimport.server.rest_server")
    if module is None:
        return importlib.import_module("dbimport.server.rest_server")
    return importlib.reload(module)


@pytest.fixture
def client(rest_server: ModuleType) -> Iterator[TestClient]:
    with TestClient(rest_server.app) as test_client:
        yield test_client


@pytest.fixture
def user(rest_server: ModuleType, db_connection: sa.Connection) -> None:
    db_connection.execute(
        sa.text("INSERT INTO auth_users (username, password) VALUES (:user, :hash)"),
        {"user": USERNAME, "hash": rest_server.get_password_hash(PASSWORD)},
    )


@pytest.fixture
def auth_headers(client: TestClient, user: None) -> dict[str, str]:
    response = client.post(
        "/oauth2/access_token", data={"username": USERNAME, "password": PASSWORD}
    )
    return {"Authorization": f"Bearer {response.json()['access_token']}"}


def _add_import_table(conn: sa.Connection, hive_db: str, dbalias: str) -> None:
    insert_row(
        conn,
        "import_tables",
        hive_db=hive_db,
        hive_table="orders",
        dbalias=dbalias,
        source_schema="src",
        source_table="orders",
        import_phase_type="full",
        etl_phase_type="truncate_insert",
    )


def test_status_returns_ok_and_version(client: TestClient) -> None:
    response = client.get("/status")

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "version": constants.VERSION}


def test_protected_route_without_token_returns_401(client: TestClient) -> None:
    response = client.get("/connection")

    assert response.status_code == 401


def test_login_with_valid_credentials_returns_bearer_token(
    client: TestClient, user: None
) -> None:
    response = client.post(
        "/oauth2/access_token", data={"username": USERNAME, "password": PASSWORD}
    )

    assert response.status_code == 200
    assert response.json()["token_type"] == "bearer"
    assert response.json()["access_token"]


def test_login_with_wrong_password_returns_401(client: TestClient, user: None) -> None:
    response = client.post(
        "/oauth2/access_token", data={"username": USERNAME, "password": "wrong"}
    )

    assert response.status_code == 401


def test_login_with_an_unknown_authentication_method_returns_401_and_logs_it(
    client: TestClient,
    user: None,
    rest_server: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(rest_server, "AUTHENTICATION_METHOD", "ldap")

    with caplog.at_level(logging.ERROR, logger="restServer"):
        response = client.post(
            "/oauth2/access_token", data={"username": USERNAME, "password": PASSWORD}
        )

    assert response.status_code == 401
    assert [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR] == [
        "Unknown REST server authentication method 'ldap'"
    ]


def test_protected_route_with_token_returns_200(
    client: TestClient, auth_headers: dict[str, str]
) -> None:
    response = client.get("/connection", headers=auth_headers)

    assert response.status_code == 200
    assert response.json() == []


def test_import_tables_on_connection_lists_tables_of_that_connection(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_import_table(db_connection, hive_db="salesdb", dbalias="src_conn")

    response = client.get("/import/table/src_conn", headers=auth_headers)

    assert response.status_code == 200
    assert [(t["database"], t["connection"]) for t in response.json()] == [
        ("salesdb", "src_conn")
    ]


@pytest.mark.xfail(
    reason="Known bug: GET /import/table/{database} has the same path as "
    "GET /import/table/{connection}, so the database lookup is unreachable",
    raises=AssertionError,
    strict=True,
)
def test_import_tables_in_database_lists_tables_of_that_database(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_import_table(db_connection, hive_db="salesdb", dbalias="src_conn")

    response = client.get("/import/table/salesdb", headers=auth_headers)

    assert [t["database"] for t in response.json()] == ["salesdb"]


def test_login_with_unknown_user_returns_401(rest_server: ModuleType) -> None:
    with TestClient(rest_server.app, raise_server_exceptions=False) as client:
        response = client.post(
            "/oauth2/access_token", data={"username": "nobody", "password": "x"}
        )

    assert response.status_code == 401


def test_get_config_does_not_return_the_secret_key(
    client: TestClient, auth_headers: dict[str, str]
) -> None:
    response = client.get("/config/get_config", headers=auth_headers)

    assert response.status_code == 200
    assert "restserver_secret_key" not in response.json()


def test_get_config_hides_the_admin_keys_from_other_users(
    client: TestClient, auth_headers: dict[str, str]
) -> None:
    response = client.get("/config/get_config", headers=auth_headers)

    assert [response.json()[key] for key in ADMIN_KEYS] == [None, None, None]
    assert response.json()["timezone"] == "UTC"


def test_get_config_ignores_rows_of_unknown_keys(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(
        db_connection, "configuration", configKey="sqoop_max_mappers", valueInt=4
    )

    response = client.get("/config/get_config", headers=auth_headers)

    assert response.status_code == 200
    assert "sqoop_max_mappers" not in response.json()


@pytest.mark.parametrize(
    ("change", "status_code", "detail"),
    [
        (
            {"airflow_major_version": 3},
            400,
            "The only valid values of 'airflow_major_version' are 1 and 2",
        ),
        (
            {"restserver_authentication_method": "ldap"},
            400,
            "The only valid values of 'restserver_authentication_method' are"
            " 'local' and 'pam'",
        ),
        ({"timezone": " "}, 400, "'timezone' must not be empty"),
        (
            {"restserver_admin_user": "tester"},
            403,
            "You are not allowed to update 'restserver_admin_user'",
        ),
        (
            {"restserver_authentication_method": "pam"},
            403,
            "You are not allowed to update 'restserver_authentication_method'",
        ),
        (
            {"restserver_token_ttl": 60},
            403,
            "You are not allowed to update 'restserver_token_ttl'",
        ),
    ],
)
def test_update_config_invalid_or_admin_only_change_is_rejected(
    client: TestClient,
    auth_headers: dict[str, str],
    change: dict[str, object],
    status_code: int,
    detail: str,
) -> None:
    response = client.post("/config/update_config", json=change, headers=auth_headers)

    assert response.status_code == status_code
    assert response.json() == {"detail": detail}


def test_update_config_stores_the_new_values(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    response = client.post(
        "/config/update_config",
        json={"rest_timeout": 9, "airflow_disable": True, "timezone": "UTC+1"},
        headers=auth_headers,
    )

    assert response.status_code == 200
    rows = db_connection.execute(
        sa.text(
            "SELECT configKey, valueInt, valueStr FROM configuration "
            "WHERE configKey IN ('rest_timeout', 'airflow_disable', 'timezone')"
        )
    )
    assert {row[0]: row[1:] for row in rows} == {
        "rest_timeout": (9, None),
        "airflow_disable": (1, None),
        "timezone": (None, "UTC+1"),
    }


def test_update_config_leaves_the_other_keys_unchanged(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    query = sa.text(
        "SELECT configKey, valueInt, valueStr FROM configuration "
        "WHERE configKey NOT IN ('rest_timeout', 'timezone') ORDER BY configKey"
    )
    before = db_connection.execute(query).all()

    response = client.post(
        "/config/update_config",
        json={"rest_timeout": 9, "timezone": "UTC+1"},
        headers=auth_headers,
    )

    assert response.status_code == 200
    assert db_connection.execute(query).all() == before


def test_update_config_the_database_refuses_ends_its_transaction(
    rest_server: ModuleType, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    with TestClient(rest_server.app, raise_server_exceptions=False) as client:
        response = client.post(
            "/config/update_config",
            json={"airflow_dag_file_group": NOT_LATIN1},
            headers=auth_headers,
        )

    # An open transaction on the table would make the TRUNCATE wait.
    db_connection.execute(
        sa.text("SET STATEMENT lock_wait_timeout = 2 FOR TRUNCATE TABLE configuration")
    )
    assert response.status_code == 422


def test_import_table_update_stores_the_changed_settings(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="src_conn", jdbc_url="x")
    table = {
        "connection": "src_conn",
        "source_schema": "src",
        "source_table": "orders",
        "import_phase_type": "full",
        "etl_phase_type": "truncate_insert",
        "import_tool": "spark",
        "etl_engine": "spark",
    }
    changes = {"validation_method": "customQuery", "merge_compaction_method": "major"}

    created = client.post(
        "/import/table/salesdb/orders", json=table, headers=auth_headers
    )
    updated = client.post(
        "/import/table/salesdb/orders", json=table | changes, headers=auth_headers
    )

    assert (created.status_code, updated.status_code) == (200, 200)
    row = db_connection.execute(
        sa.text(
            "SELECT validationMethod, mergeCompactionMethod FROM import_tables "
            "WHERE hive_db = 'salesdb' AND hive_table = 'orders'"
        )
    ).one()
    assert tuple(row) == ("customQuery", "major")


def test_export_table_update_stores_the_changed_settings(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    table = {
        "export_type": "full",
        "export_tool": "spark",
        "database": "salesdb",
        "table": "orders",
    }
    changes = {"validation_method": "customQuery", "force_create_temp_table": True}

    created = client.post(
        "/export/table/tgt_conn/tgt/orders", json=table, headers=auth_headers
    )
    updated = client.post(
        "/export/table/tgt_conn/tgt/orders", json=table | changes, headers=auth_headers
    )

    assert (created.status_code, updated.status_code) == (200, 200)
    row = db_connection.execute(
        sa.text(
            "SELECT validationMethod, forceCreateTempTable FROM export_tables "
            "WHERE dbalias = 'tgt_conn' AND target_table = 'orders'"
        )
    ).one()
    assert tuple(row) == ("customQuery", 1)


@pytest.fixture
def admin_headers(client: TestClient) -> dict[str, str]:
    # The REST server creates the admin user with password "admin" at start.
    response = client.post(
        "/oauth2/access_token", data={"username": "admin", "password": "admin"}
    )
    return {"Authorization": f"Bearer {response.json()['access_token']}"}


@pytest.mark.parametrize(
    ("details", "stored"),
    [
        ({}, ("", "", "")),
        (
            {"fullname": "New User", "department": "Data", "email": "new@example.org"},
            ("New User", "Data", "new@example.org"),
        ),
    ],
)
def test_create_user_stores_the_given_or_empty_details(
    client: TestClient,
    admin_headers: dict[str, str],
    db_connection: sa.Connection,
    details: dict[str, str],
    stored: tuple[str, str, str],
) -> None:
    response = client.post(
        "/users/create_user",
        json={"username": "newuser", "password": "pw", "disabled": False} | details,
        headers=admin_headers,
    )

    assert response.status_code == 200
    row = db_connection.execute(
        sa.text(
            "SELECT fullname, department, email FROM auth_users "
            "WHERE username = 'newuser'"
        )
    ).one()
    assert tuple(row) == stored


def _auth_user(conn: sa.Connection, username: str) -> sa.Row[tuple[object, ...]] | None:
    return conn.execute(
        sa.text(
            "SELECT username, password, disabled, fullname, department, email "
            "FROM auth_users WHERE username = :user"
        ),
        {"user": username},
    ).one_or_none()


def test_rest_server_start_creates_the_admin_user_once(
    rest_server: ModuleType, db_connection: sa.Connection
) -> None:
    first = _auth_user(db_connection, "admin")
    importlib.reload(rest_server)

    second = _auth_user(db_connection, "admin")
    assert first is not None
    assert second == first
    assert rest_server.verify_password("admin", first.password)
    assert (first.disabled, first.fullname, first.department, first.email) == (
        0,
        "",
        "",
        "",
    )


def test_create_user_that_exists_returns_409(
    client: TestClient, admin_headers: dict[str, str], user: None
) -> None:
    response = client.post(
        "/users/create_user",
        json={"username": USERNAME, "password": "pw", "disabled": False},
        headers=admin_headers,
    )

    assert response.status_code == 409


def test_create_user_as_other_user_returns_403(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    response = client.post(
        "/users/create_user",
        json={"username": "newuser", "password": "pw", "disabled": False},
        headers=auth_headers,
    )

    assert response.status_code == 403
    assert _auth_user(db_connection, "newuser") is None


@pytest.mark.parametrize(
    ("stored_password", "shown_password"),
    [
        (None, "<encrypted>"),
        ("$2b$12$hash", "<encrypted>"),
        (
            "arn:aws:secretsmanager:eu-north-1:1:secret:pw",
            "arn:aws:secretsmanager:eu-north-1:1:secret:pw",
        ),
    ],
)
def test_get_user_returns_the_details_and_hides_a_local_password(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    stored_password: str | None,
    shown_password: str,
) -> None:
    insert_row(
        db_connection,
        "auth_users",
        username="other",
        password=stored_password,
        disabled=1,
        fullname="Other User",
        department="Data",
        email="other@example.org",
    )

    response = client.get("/users/other", headers=auth_headers)

    assert response.status_code == 200
    assert response.json() == {
        "username": "other",
        "password": shown_password,
        "disabled": True,
        "fullname": "Other User",
        "department": "Data",
        "email": "other@example.org",
    }


def test_get_unknown_user_returns_404(
    client: TestClient, auth_headers: dict[str, str]
) -> None:
    response = client.get("/users/nobody", headers=auth_headers)

    assert response.status_code == 404


def test_update_user_changes_only_the_given_details(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    before = _auth_user(db_connection, USERNAME)

    response = client.post(
        f"/users/{USERNAME}/update",
        json={"fullname": "Test User", "email": "test@example.org"},
        headers=auth_headers,
    )

    assert response.status_code == 200
    assert response.json() == {
        "username": USERNAME,
        "password": "<encrypted>",
        "disabled": False,
        "fullname": "Test User",
        "department": "",
        "email": "test@example.org",
    }
    after = _auth_user(db_connection, USERNAME)
    assert before is not None and after is not None
    assert after.password == before.password
    assert (after.disabled, after.fullname, after.department, after.email) == (
        0,
        "Test User",
        "",
        "test@example.org",
    )


def test_update_user_as_admin_can_disable_another_user(
    client: TestClient,
    admin_headers: dict[str, str],
    user: None,
    db_connection: sa.Connection,
) -> None:
    response = client.post(
        f"/users/{USERNAME}/update", json={"disabled": True}, headers=admin_headers
    )

    assert response.status_code == 200
    row = _auth_user(db_connection, USERNAME)
    assert row is not None and row.disabled == 1


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("POST", "/users/other/update", {"fullname": "x"}),
        ("POST", "/users/other/change_password", {"new_password": "x"}),
        ("DELETE", "/users/other/delete", {}),
    ],
)
def test_change_of_another_user_as_other_user_returns_403(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    method: str,
    path: str,
    body: dict[str, str],
) -> None:
    insert_row(db_connection, "auth_users", username="other", password="$2b$12$hash")
    before = _auth_user(db_connection, "other")

    response = client.request(method, path, json=body, headers=auth_headers)

    assert response.status_code == 403
    assert _auth_user(db_connection, "other") == before


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("POST", "/users/nobody/update", {"fullname": "x"}),
        ("POST", "/users/nobody/change_password", {"new_password": "x"}),
        ("DELETE", "/users/nobody/delete", {}),
    ],
)
def test_change_of_unknown_user_returns_404(
    client: TestClient,
    admin_headers: dict[str, str],
    method: str,
    path: str,
    body: dict[str, str],
) -> None:
    response = client.request(method, path, json=body, headers=admin_headers)

    assert response.status_code == 404


def _login(client: TestClient, username: str, password: str) -> int:
    response = client.post(
        "/oauth2/access_token", data={"username": username, "password": password}
    )
    return response.status_code


def test_change_own_password_with_the_current_password_replaces_it(
    client: TestClient, auth_headers: dict[str, str]
) -> None:
    response = client.post(
        f"/users/{USERNAME}/change_password",
        json={"old_password": PASSWORD, "new_password": "new secret"},
        headers=auth_headers,
    )

    assert response.status_code == 200
    assert _login(client, USERNAME, "new secret") == 200
    assert _login(client, USERNAME, PASSWORD) == 401


def test_change_own_password_with_a_wrong_current_password_returns_403(
    client: TestClient, auth_headers: dict[str, str]
) -> None:
    response = client.post(
        f"/users/{USERNAME}/change_password",
        json={"old_password": "wrong", "new_password": "new secret"},
        headers=auth_headers,
    )

    assert response.status_code == 403
    assert _login(client, USERNAME, PASSWORD) == 200


def test_change_own_password_without_the_current_password_returns_403(
    client: TestClient, auth_headers: dict[str, str]
) -> None:
    response = client.post(
        f"/users/{USERNAME}/change_password",
        json={"new_password": "new secret"},
        headers=auth_headers,
    )

    assert response.status_code == 403
    assert _login(client, USERNAME, PASSWORD) == 200


def test_change_password_as_admin_needs_no_current_password(
    client: TestClient, admin_headers: dict[str, str], user: None
) -> None:
    response = client.post(
        f"/users/{USERNAME}/change_password",
        json={"new_password": "set by admin"},
        headers=admin_headers,
    )

    assert response.status_code == 200
    assert _login(client, USERNAME, "set by admin") == 200


@pytest.mark.parametrize("body", [None, {}])
def test_delete_user_as_admin_removes_the_user(
    client: TestClient,
    admin_headers: dict[str, str],
    user: None,
    db_connection: sa.Connection,
    body: dict[str, str] | None,
) -> None:
    response = client.request(
        "DELETE", f"/users/{USERNAME}/delete", json=body, headers=admin_headers
    )

    assert response.status_code == 200
    assert _auth_user(db_connection, USERNAME) is None
    assert _auth_user(db_connection, "admin") is not None


@pytest.mark.parametrize("name", ["admin", "ADMIN"])
def test_delete_of_the_admin_user_returns_403(
    client: TestClient,
    admin_headers: dict[str, str],
    db_connection: sa.Connection,
    name: str,
) -> None:
    response = client.request(
        "DELETE", f"/users/{name}/delete", json={}, headers=admin_headers
    )

    assert response.status_code == 403
    assert _auth_user(db_connection, "admin") is not None


def test_get_jdbc_drivers_lists_the_drivers_in_database_type_order(
    client: TestClient, auth_headers: dict[str, str]
) -> None:
    response = client.get("/config/get_jdbc_drivers", headers=auth_headers)

    assert response.status_code == 200
    drivers = response.json()
    # database_type is an ENUM: the database sorts by the order of its values.
    assert [driver["database_type"] for driver in drivers] == [
        "DB2 AS400",
        "DB2 UDB",
        "MySQL",
        "Oracle",
        "PostgreSQL",
        "Progress DB",
        "SQL Server",
        "SQL Server",
        "CacheDB",
        "Snowflake",
        "Informix",
        "SQL Anywhere",
    ]
    assert {
        "database_type": "PostgreSQL",
        "version": "default",
        "driver": "org.postgresql.Driver",
        "classpath": "add path to JAR file",
    } in drivers


DRIVER_ROW = sa.text(
    "SELECT driver, classpath FROM jdbc_connections_drivers "
    "WHERE database_type = 'PostgreSQL' AND version = 'default'"
)


def test_update_jdbc_driver_stores_driver_and_classpath(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    driver = {
        "database_type": "PostgreSQL",
        "version": "default",
        "driver": "org.example.Driver",
        "classpath": "/opt/jdbc/postgresql.jar",
    }

    response = client.post(
        "/config/update_jdbc_driver", json=driver, headers=auth_headers
    )

    assert response.status_code == 200
    assert tuple(db_connection.execute(DRIVER_ROW).one()) == (
        "org.example.Driver",
        "/opt/jdbc/postgresql.jar",
    )


def test_update_jdbc_driver_of_unknown_version_returns_400(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    driver = {
        "database_type": "PostgreSQL",
        "version": "no_such_version",
        "driver": "org.example.Driver",
        "classpath": "/opt/jdbc/postgresql.jar",
    }

    response = client.post(
        "/config/update_jdbc_driver", json=driver, headers=auth_headers
    )

    assert response.status_code == 400
    assert (
        db_connection.execute(
            sa.text("SELECT COUNT(*) FROM jdbc_connections_drivers")
        ).scalar_one()
        == 12
    )


def test_update_jdbc_driver_with_its_current_values_returns_200(
    client: TestClient, auth_headers: dict[str, str]
) -> None:
    driver = {
        "database_type": "PostgreSQL",
        "version": "default",
        "driver": "org.postgresql.Driver",
        "classpath": "add path to JAR file",
    }

    response = client.post(
        "/config/update_jdbc_driver", json=driver, headers=auth_headers
    )

    assert response.status_code == 200


MYSQL_URL = "jdbc:mysql://source.example:3306/sourcedb"


def _add_connections(conn: sa.Connection) -> None:
    insert_row(conn, "jdbc_connections", dbalias="sales_mysql", jdbc_url=MYSQL_URL)
    insert_row(conn, "jdbc_connections", dbalias="hr_other", jdbc_url="x")
    insert_row(
        conn,
        "jdbc_connections",
        dbalias="sales_other",
        jdbc_url="x",
        owner="team",
    )


def test_get_all_connections_lists_names_urls_and_server_types_by_name(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_connections(db_connection)

    response = client.get("/connection", headers=auth_headers)

    assert response.status_code == 200
    assert response.headers["content-rows"] == "3"
    assert response.json() == [
        {"name": "hr_other", "connection_string": "x", "server_type": None},
        {"name": "sales_mysql", "connection_string": MYSQL_URL, "server_type": "MySQL"},
        {"name": "sales_other", "connection_string": "x", "server_type": None},
    ]


def test_get_all_connections_with_list_only_name_leaves_out_the_details(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_connections(db_connection)

    response = client.get("/connection?list_only_name=true", headers=auth_headers)

    assert response.json() == [
        {"name": "hr_other"},
        {"name": "sales_mysql"},
        {"name": "sales_other"},
    ]


@pytest.mark.parametrize(
    ("search", "expected", "total"),
    [
        ({"name": "sales*"}, ["sales_mysql", "sales_other"], "2"),
        ({"name": "sales_other"}, ["sales_other"], "1"),
        ({"name": "sales*", "owner": "team"}, ["sales_other"], "1"),
        ({"name": "*", "owner": ""}, ["hr_other", "sales_mysql", "sales_other"], "3"),
    ],
)
def test_search_connections_filters_by_value_or_wildcard(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    search: dict[str, str],
    expected: list[str],
    total: str,
) -> None:
    _add_connections(db_connection)

    response = client.post("/connection/search", json=search, headers=auth_headers)

    assert response.status_code == 200
    assert sorted(c["name"] for c in response.json()) == expected
    assert response.headers["content-total-rows"] == total


CONNECTION_ROW = sa.text(
    "SELECT jdbc_url, owner, force_string, create_datalake_import, "
    "create_foreign_keys, atlas_discovery, timewindow_start, description "
    "FROM jdbc_connections WHERE dbalias = 'new_conn'"
)


def test_update_connection_creates_a_connection_with_defaults(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    connection = {
        "name": "new_conn",
        "connection_string": MYSQL_URL,
        "owner": "team",
        "time_window_start": "08:00:00",
    }

    response = client.post("/connection", json=connection, headers=auth_headers)

    assert response.status_code == 200
    assert tuple(db_connection.execute(CONNECTION_ROW).one()) == (
        MYSQL_URL,
        "team",
        0,
        1,
        1,
        1,
        timedelta(hours=8),
        None,
    )


def test_update_connection_replaces_every_column_of_an_existing_connection(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(
        db_connection,
        "jdbc_connections",
        dbalias="new_conn",
        jdbc_url="x",
        owner="team",
        description="old",
        force_string=1,
    )
    connection = {"name": "new_conn", "connection_string": MYSQL_URL}

    response = client.post("/connection", json=connection, headers=auth_headers)

    assert response.status_code == 200
    assert tuple(db_connection.execute(CONNECTION_ROW).one()) == (
        MYSQL_URL,
        None,
        0,
        1,
        1,
        1,
        None,
        None,
    )


def test_update_connection_with_invalid_time_returns_400_and_stores_nothing(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    connection = {
        "name": "new_conn",
        "connection_string": MYSQL_URL,
        "time_window_start": "8:00",
    }

    response = client.post("/connection", json=connection, headers=auth_headers)

    assert response.status_code == 400
    assert response.json() == "Invalid value for time_window_start"
    assert (
        db_connection.execute(
            sa.text("SELECT COUNT(*) FROM jdbc_connections")
        ).scalar_one()
        == 0
    )


def test_get_connection_returns_its_details(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(
        db_connection,
        "jdbc_connections",
        dbalias="sales_mysql",
        jdbc_url=MYSQL_URL,
        credentials="encrypted",
        datalake_source="sales",
        max_import_sessions=4,
        timewindow_start="22:00:00",
        timewindow_stop="02:30:00",
        timewindow_timezone="UTC",
        operator_notes="notes",
        contact_info="contact",
        description="description",
        owner="team",
        environment="Production",
        seed_file="/opt/seed",
        atlas_include_filter="sales.*",
        atlas_last_discovery="2026-01-15 09:00:00",
    )

    response = client.get("/connection/sales_mysql", headers=auth_headers)

    assert response.status_code == 200
    assert response.json() == {
        "name": "sales_mysql",
        "connection_string": MYSQL_URL,
        "private_key_path": None,
        "public_key_path": None,
        "credentials": "encrypted",
        "source": "sales",
        "force_string": 0,
        "max_sessions": 4,
        "create_datalake_import": True,
        "time_window_start": "22:00:00",
        "time_window_stop": "02:30:00",
        "time_window_timezone": "UTC",
        "operator_notes": "notes",
        "contact_information": "contact",
        "description": "description",
        "owner": "team",
        "environment": "Production",
        "seed_file": "/opt/seed",
        "create_foreign_key": True,
        "atlas_discovery": True,
        "atlas_include_filter": "sales.*",
        "atlas_exclude_filter": None,
        "atlas_last_discovery": "2026-01-15T09:00:00+00:00",
    }


def test_saving_a_connection_with_the_body_of_get_keeps_every_column(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    # The UI saves a connection with the body that GET returned.
    insert_row(
        db_connection,
        "jdbc_connections",
        dbalias="sales_mysql",
        jdbc_url=MYSQL_URL,
        private_key_path="/keys/private.pem",
        public_key_path="/keys/public.pem",
        credentials="encrypted",
        datalake_source="sales",
        max_import_sessions=4,
        force_string=1,
        create_datalake_import=0,
        timewindow_start="22:00:00",
        timewindow_stop="02:30:00",
        timewindow_timezone="UTC",
        operator_notes="notes",
        create_foreign_keys=0,
        contact_info="contact",
        description="description",
        owner="team",
        atlas_discovery=0,
        atlas_include_filter="sales.*",
        atlas_exclude_filter="tmp.*",
        atlas_last_discovery="2026-01-15 09:00:00",
        environment="Production",
        seed_file="/opt/seed",
    )
    row = sa.text("SELECT * FROM jdbc_connections")
    before = db_connection.execute(row).one()
    details = client.get("/connection/sales_mysql", headers=auth_headers).json()

    response = client.post("/connection", json=details, headers=auth_headers)

    assert response.status_code == 200
    assert db_connection.execute(row).one() == before


def test_get_connection_of_unknown_connection_returns_404_and_ends_its_transaction(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    response = client.get("/connection/no_such_conn", headers=auth_headers)

    # An open transaction on the table would make the TRUNCATE wait.
    db_connection.execute(
        sa.text(
            "SET STATEMENT lock_wait_timeout = 2, foreign_key_checks = 0 "
            "FOR TRUNCATE TABLE jdbc_connections"
        )
    )
    assert response.status_code == 404


@pytest.mark.parametrize(
    ("dbalias", "status_code", "remaining"), [("hr_other", 200, 2), ("nope", 404, 3)]
)
def test_delete_connection_removes_it_or_returns_404_when_unknown(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    dbalias: str,
    status_code: int,
    remaining: int,
) -> None:
    _add_connections(db_connection)

    response = client.delete(f"/connection/{dbalias}", headers=auth_headers)

    assert response.status_code == status_code
    assert (
        db_connection.execute(
            sa.text("SELECT COUNT(*) FROM jdbc_connections")
        ).scalar_one()
        == remaining
    )


def test_delete_connection_used_by_a_task_returns_409_and_keeps_it(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="src_conn", jdbc_url="x")
    insert_row(
        db_connection,
        "airflow_tasks",
        dag_name="dag_a",
        task_name="prepare",
        task_type="shell script",
        placement="before main",
        jdbc_dbalias="src_conn",
    )

    response = client.delete("/connection/src_conn", headers=auth_headers)

    assert response.status_code == 409
    assert response.json() == {"detail": "The entry is still in use"}
    assert db_connection.execute(
        sa.text("SELECT dbalias FROM jdbc_connections")
    ).scalars().all() == ["src_conn"]


def test_save_connection_with_an_unknown_environment_returns_422_and_saves_nothing(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    body = {
        "name": "sales_mysql",
        "connection_string": "jdbc:mysql://h:3306/d",
        "environment": "nope",
    }

    response = client.post("/connection", json=body, headers=auth_headers)

    assert response.status_code == 422
    assert response.json() == {
        "detail": "A value refers to an entry that does not exist"
    }
    assert (
        db_connection.execute(
            sa.text("SELECT COUNT(*) FROM jdbc_connections")
        ).scalar_one()
        == 0
    )


def _add_table(
    conn: sa.Connection,
    hive_db: str = "salesdb",
    hive_table: str = "orders",
    /,
    **values: object,
) -> int:
    insert_row(
        conn,
        "import_tables",
        **{
            "hive_db": hive_db,
            "hive_table": hive_table,
            "dbalias": "src_conn",
            "source_schema": "src",
            "source_table": hive_table,
            "import_phase_type": "full",
            "etl_phase_type": "truncate_insert",
            **values,
        },
    )
    table_id: int = conn.execute(
        sa.text(
            "SELECT table_id FROM import_tables WHERE hive_db = :d AND hive_table = :t"
        ),
        {"d": hive_db, "t": hive_table},
    ).scalar_one()
    return table_id


def _tables(conn: sa.Connection) -> list[tuple[str, str]]:
    query = "SELECT hive_db, hive_table FROM import_tables ORDER BY hive_db, hive_table"
    return [(row[0], row[1]) for row in conn.execute(sa.text(query))]


def test_import_discover_search_passes_the_naming_options_as_manage_flags(
    client: TestClient,
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    commands: list[list[str]] = []

    def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        commands.append(command)
        return subprocess.CompletedProcess(command, 0, stdout=b"[]")

    monkeypatch.setattr(subprocess, "run", run)
    body = {
        "database": "salesdb",
        "connection": "src_conn",
        "schema_filter": None,
        "table_filter": None,
        "add_schema_to_table": True,
        "add_counter_to_table": True,
        "counter_start": 5,
        "add_custom_text": "x",
    }

    response = client.post("/import/discover/search", json=body, headers=auth_headers)

    assert response.status_code == 200
    assert [arg for arg in commands[0] if arg.startswith("--")] == [
        "--addImportTable",
        "--addSchemaToTable",
        "--addCounterToTable",
        "--counterStart",
        "--addCustomText",
        "--quiet",
        "--jsonOutput",
    ]


def test_get_all_import_databases_summarises_each_database(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_table(
        db_connection,
        "salesdb",
        "orders",
        last_update_from_source="2026-01-15 09:00:00",
        sqoop_last_size=100,
        sqoop_last_rows=10,
    )
    _add_table(
        db_connection,
        "salesdb",
        "lines",
        last_update_from_source="2026-01-16 09:00:00",
        sqoop_last_size=50,
        sqoop_last_rows=5,
    )
    _add_table(db_connection, "hrdb", "staff")

    response = client.get("/import/db", headers=auth_headers)

    assert response.status_code == 200
    assert sorted(response.json(), key=lambda db: db["name"]) == [
        {
            "name": "hrdb",
            "tables": 1,
            "last_import": "",
            "last_size": 0,
            "last_rows": 0,
        },
        {
            "name": "salesdb",
            "tables": 2,
            "last_import": "2026-01-16T09:00:00+00:00",
            "last_size": 150,
            "last_rows": 15,
        },
    ]
    assert response.headers["content-rows"] == "2"


def _add_search_tables(conn: sa.Connection) -> None:
    _add_table(conn, "salesdb", "orders")
    _add_table(conn, "salesdb", "lines", import_phase_type="incr")
    _add_table(
        conn,
        "hrdb",
        "staff",
        dbalias="hr_conn",
        include_in_airflow=0,
        operator_notes="hr team",
    )


@pytest.mark.parametrize(
    ("search", "expected"),
    [
        ({"database": "salesdb"}, [("salesdb", "lines"), ("salesdb", "orders")]),
        ({"database": "sales*"}, [("salesdb", "lines"), ("salesdb", "orders")]),
        ({"table": "%e%"}, [("salesdb", "lines"), ("salesdb", "orders")]),
        ({"import_phase_type": "incr"}, [("salesdb", "lines")]),
        ({"connection": "hr_conn", "table": "*"}, [("hrdb", "staff")]),
        ({"include_in_airflow": False}, [("hrdb", "staff")]),
        (
            {
                "database": "hrdb",
                "table": "staff",
                "connection": "hr_conn",
                "source_schema": "src",
                "source_table": "staff",
                "import_phase_type": "full",
                "etl_phase_type": "truncate_insert",
                "import_tool": "spark",
                "etl_engine": "hive",
                "include_in_airflow": False,
                "operator_notes": "hr*",
            },
            [("hrdb", "staff")],
        ),
        (
            {"database": ""},
            [("hrdb", "staff"), ("salesdb", "lines"), ("salesdb", "orders")],
        ),
    ],
)
def test_search_import_tables_filters_by_value_or_wildcard(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    search: dict[str, object],
    expected: list[tuple[str, str]],
) -> None:
    _add_search_tables(db_connection)

    response = client.post("/import/search", json=search, headers=auth_headers)

    assert response.status_code == 200
    found = sorted((t["database"], t["table"]) for t in response.json())
    assert found == expected
    assert response.headers["content-total-rows"] == str(len(expected))


def test_search_import_tables_returns_the_list_fields(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_table(
        db_connection,
        import_tool="sqoop",
        etl_engine="spark",
        last_update_from_source="2026-01-15 09:00:00",
        operator_notes="notes",
    )

    response = client.post(
        "/import/search", json={"database": "salesdb"}, headers=auth_headers
    )

    assert response.json() == [
        {
            "database": "salesdb",
            "table": "orders",
            "connection": "src_conn",
            "source_schema": "src",
            "source_table": "orders",
            "import_phase_type": "full",
            "etl_phase_type": "truncate_insert",
            "import_tool": "sqoop",
            "etl_engine": "spark",
            "last_update_from_source": "2026-01-15T09:00:00+00:00",
            "include_in_airflow": True,
            "operator_notes": "notes",
        }
    ]


DETAILS_ROW = {
    "import_phase_type": "incr",
    "etl_phase_type": "merge",
    "import_tool": "sqoop",
    "etl_engine": "spark",
    "last_update_from_source": "2026-01-15 09:00:00",
    "sqoop_sql_where_addition": "a = 1",
    "nomerge_ingestion_sql_addition": "b = 2",
    "include_in_airflow": 0,
    "airflow_priority": 5,
    "validate_import": 0,
    "validationMethod": "customQuery",
    "validate_source": "sqoop",
    "validate_diff_allowed": 7,
    "validationCustomQuerySourceSQL": "select 1",
    "validationCustomQueryHiveSQL": "select 2",
    "validationCustomQueryValidateImportTable": 0,
    "truncate_hive": 0,
    "mappers": 3,
    "soft_delete_during_merge": 1,
    "source_rowcount": 10,
    "source_rowcount_incr": 2,
    "hive_rowcount": 9,
    "validationCustomQuerySourceValue": "[1]",
    "validationCustomQueryHiveValue": "[2]",
    "incr_mode": "append",
    "incr_column": "id",
    "incr_validation_method": "incr",
    "incr_minvalue": "1",
    "incr_maxvalue": "5",
    "incr_minvalue_pending": "5",
    "incr_maxvalue_pending": "9",
    "pk_column_override": "id",
    "pk_column_override_mergeonly": "id2",
    "hive_merge_heap": 2048,
    "hive_split_count": 4,
    "spark_executor_memory": "2g",
    "spark_executors": 3,
    "split_by_column": "id",
    "sqoop_query": "select x",
    "sqoop_options": "--opt",
    "sqoop_last_size": 1000,
    "sqoop_last_rows": 10,
    "sqoop_last_mappers": 2,
    "sqoop_last_execution": 1700000000,
    "sqoop_use_generated_sql": 0,
    "sqoop_allow_text_splitter": 1,
    "force_string": 1,
    "comment": "the orders",
    "generated_hive_column_definition": "(a int)",
    "generated_sqoop_query": "select gen",
    "generated_sqoop_options": "--gen",
    "generated_pk_columns": "id",
    "generated_foreign_keys": "fk",
    "datalake_source": "sales",
    "operator_notes": "notes",
    "copy_finished": "2026-01-16 10:00:00",
    "copy_slave": 1,
    "create_foreign_keys": 0,
    "invalidate_impala": 1,
    "custom_max_query": "select max(x)",
    "mergeCompactionMethod": "minor",
    "sourceTableType": "view",
    "import_database": "imp_db",
    "import_table": "imp_tbl",
    "history_database": "hist_db",
    "history_table": "hist_tbl",
}

DETAILS = {
    "database": "salesdb",
    "table": "orders",
    "connection": "src_conn",
    "source_schema": "src",
    "source_table": "orders",
    "import_phase_type": "incr",
    "etl_phase_type": "merge",
    "import_tool": "sqoop",
    "etl_engine": "spark",
    "last_update_from_source": "2026-01-15T09:00:00+00:00",
    "sql_where_addition": "a = 1",
    "nomerge_ingestion_sql_addition": "b = 2",
    "include_in_airflow": False,
    "airflow_priority": 5,
    "validate_import": False,
    "validation_method": "customQuery",
    "validate_source": "sqoop",
    "validate_diff_allowed": 7,
    "validation_custom_query_source_sql": "select 1",
    "validation_custom_query_hive_sql": "select 2",
    "validation_custom_query_validate_import_table": False,
    "sql_sessions": 3,
    "soft_delete_during_merge": True,
    "source_rowcount": 10,
    "source_rowcount_incr": 2,
    "target_rowcount": 9,
    "validation_custom_query_source_value": "[1]",
    "validation_custom_query_hive_value": "[2]",
    "incr_mode": "append",
    "incr_column": "id",
    "incr_validation_method": "incr",
    "incr_minvalue": "1",
    "incr_maxvalue": "5",
    "incr_minvalue_pending": "5",
    "incr_maxvalue_pending": "9",
    "pk_column_override": "id",
    "pk_column_override_mergeonly": "id2",
    "hive_container_size": 2048,
    "split_count": 4,
    "spark_executor_memory": "2g",
    "spark_executors": 3,
    "split_by_column": "id",
    "sqoop_custom_query": "select x",
    "sqoop_options": "--opt",
    "last_size": 1000,
    "last_rows": 10,
    "last_sql_sessions": 2,
    "last_execution": 1700000000,
    "sqoop_use_generated_sql": False,
    "allow_text_splitter": True,
    "force_string": 1,
    "comment": "the orders",
    "generated_hive_column_definition": "(a int)",
    "generated_sqoop_query": "select gen",
    "generated_sqoop_options": "--gen",
    "generated_pk_columns": "id",
    "datalake_source": "sales",
    "operator_notes": "notes",
    "copy_finished": "2026-01-16T10:00:00+00:00",
    "copy_slave": True,
    "create_foreign_keys": 0,
    "invalidate_impala": 1,
    "custom_max_query": "select max(x)",
    "merge_compaction_method": "minor",
    "source_table_type": "view",
    "import_database": "imp_db",
    "import_table": "imp_tbl",
    "history_database": "hist_db",
    "history_table": "hist_tbl",
    "columns": [],
}


def test_get_import_table_details_returns_every_field(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_table(db_connection, **DETAILS_ROW)

    response = client.get(
        "/import/table/salesdb/orders?include_columns=false", headers=auth_headers
    )

    assert response.status_code == 200
    assert response.json() == DETAILS


def test_get_import_table_details_replaces_values_the_ui_cannot_show(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_table(
        db_connection, incr_mode=None, sqoop_use_generated_sql=-1, force_string=5
    )

    response = client.get(
        "/import/table/salesdb/orders?include_columns=false", headers=auth_headers
    )

    details = response.json()
    assert (
        details["incr_mode"],
        details["sqoop_use_generated_sql"],
        details["force_string"],
        details["last_update_from_source"],
        details["copy_finished"],
    ) == ("lastmodified", True, -1, None, None)


def _add_column(
    conn: sa.Connection, table_id: int, name: str, order: int, **values: object
) -> None:
    insert_row(
        conn,
        "import_columns",
        **{
            "table_id": table_id,
            "hive_db": "salesdb",
            "hive_table": "orders",
            "column_name": name,
            "column_order": order,
            "source_column_name": name.upper(),
            "column_type": "int",
            "source_column_type": "int(11)",
            "last_update_from_source": "2026-01-15 09:00:00",
            **values,
        },
    )


def test_import_table_time_reads_and_writes_in_utc_with_offset(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    in_host_zone: None,
) -> None:
    _add_table(db_connection, last_update_from_source=STORED_NOW)
    details = client.get(
        "/import/table/salesdb/orders?include_columns=false", headers=auth_headers
    ).json()
    writable = {
        key: value
        for key, value in details.items()
        if key in ImportTableDetailsWrite.model_fields
    }

    response = client.post(
        "/import/table/salesdb/orders", json=writable, headers=auth_headers
    )

    assert details["last_update_from_source"] == "2026-06-01T10:00:00+00:00"
    assert response.status_code == 200
    stored = db_connection.execute(
        sa.text("SELECT last_update_from_source FROM import_tables")
    ).scalar_one()
    assert stored == STORED_NOW


def test_get_import_table_details_includes_the_columns_in_order(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    table_id = _add_table(db_connection)
    _add_column(
        db_connection,
        table_id,
        "note",
        2,
        column_type="string",
        source_column_type="varchar(50)",
        source_database_type="mysql",
        column_name_override="remark",
        column_type_override="varchar(60)",
        sqoop_column_type="String",
        sqoop_column_type_override="Integer",
        force_string=7,
        include_in_import=0,
        comment="free text",
        operator_notes="notes",
        anonymization_function="Hash",
    )
    _add_column(db_connection, table_id, "id", 1, source_primary_key=1)

    response = client.get("/import/table/salesdb/orders", headers=auth_headers)

    assert response.json()["columns"] == [
        {
            "column_name": "id",
            "column_order": 1,
            "source_column_name": "ID",
            "column_type": "int",
            "source_column_type": "int(11)",
            "source_database_type": None,
            "column_name_override": None,
            "column_type_override": None,
            "sqoop_column_type": None,
            "sqoop_column_type_override": None,
            "force_string": -1,
            "include_in_import": True,
            "source_primary_key": 1,
            "last_update_from_source": "2026-01-15T09:00:00+00:00",
            "comment": None,
            "operator_notes": None,
            "anonymization_function": "None",
        },
        {
            "column_name": "note",
            "column_order": 2,
            "source_column_name": "NOTE",
            "column_type": "string",
            "source_column_type": "varchar(50)",
            "source_database_type": "mysql",
            "column_name_override": "remark",
            "column_type_override": "varchar(60)",
            "sqoop_column_type": "String",
            "sqoop_column_type_override": "Integer",
            "force_string": -1,
            "include_in_import": False,
            "source_primary_key": None,
            "last_update_from_source": "2026-01-15T09:00:00+00:00",
            "comment": "free text",
            "operator_notes": "notes",
            "anonymization_function": "Hash",
        },
    ]


@pytest.mark.parametrize(
    ("table", "status_code", "remaining"),
    [
        ("orders", 200, [("hrdb", "staff"), ("salesdb", "lines")]),
        ("nope", 404, [("hrdb", "staff"), ("salesdb", "lines"), ("salesdb", "orders")]),
    ],
)
def test_delete_import_table_removes_it_or_returns_404_when_unknown(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    table: str,
    status_code: int,
    remaining: list[tuple[str, str]],
) -> None:
    _add_search_tables(db_connection)

    response = client.delete(f"/import/table/salesdb/{table}", headers=auth_headers)

    assert response.status_code == status_code
    assert _tables(db_connection) == remaining


def test_bulk_delete_of_import_tables_removes_the_listed_tables(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_search_tables(db_connection)

    response = client.request(
        "DELETE",
        "/import/table",
        json=[
            {"database": "salesdb", "table": "orders"},
            {"database": "hrdb", "table": "staff"},
            {"database": "salesdb", "table": "nope"},
        ],
        headers=auth_headers,
    )

    assert response.status_code == 200
    assert _tables(db_connection) == [("salesdb", "lines")]


@pytest.mark.parametrize(
    ("method", "body"), [("DELETE", []), ("POST", {"import_tables": []})]
)
def test_bulk_change_of_import_tables_without_tables_returns_422(
    client: TestClient,
    auth_headers: dict[str, str],
    method: str,
    body: object,
) -> None:
    response = client.request(method, "/import/table", json=body, headers=auth_headers)

    assert response.status_code == 422


def test_bulk_update_of_import_tables_changes_only_the_given_fields(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_search_tables(db_connection)

    response = client.post(
        "/import/table",
        json={
            "import_tool": "sqoop",
            "include_in_airflow": False,
            "operator_notes": "moved",
            "import_tables": [
                {"database": "salesdb", "table": "orders"},
                {"database": "hrdb", "table": "staff"},
            ],
        },
        headers=auth_headers,
    )

    assert response.status_code == 200
    rows = db_connection.execute(
        sa.text(
            "SELECT hive_db, hive_table, dbalias, import_tool, include_in_airflow,"
            " operator_notes FROM import_tables ORDER BY hive_db, hive_table"
        )
    )
    assert [tuple(row) for row in rows] == [
        ("hrdb", "staff", "hr_conn", "sqoop", 0, "moved"),
        ("salesdb", "lines", "src_conn", "spark", 1, None),
        ("salesdb", "orders", "src_conn", "sqoop", 0, "moved"),
    ]


def test_bulk_update_of_import_tables_sets_every_field_it_accepts(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_table(db_connection)

    response = client.post(
        "/import/table",
        json={
            "connection": "new_conn",
            "import_phase_type": "incr",
            "etl_phase_type": "merge",
            "import_tool": "sqoop",
            "etl_engine": "hive",
            "include_in_airflow": False,
            "operator_notes": "moved",
            "import_tables": [{"database": "salesdb", "table": "orders"}],
        },
        headers=auth_headers,
    )

    assert response.status_code == 200
    row = db_connection.execute(
        sa.text(
            "SELECT dbalias, import_phase_type, etl_phase_type, import_tool,"
            " etl_engine, include_in_airflow, operator_notes FROM import_tables"
        )
    ).one()
    assert tuple(row) == ("new_conn", "incr", "merge", "sqoop", "hive", 0, "moved")


WRITE_MINIMAL = {
    "connection": "src_conn",
    "source_schema": "src",
    "source_table": "orders",
    "import_phase_type": "full",
    "etl_phase_type": "truncate_insert",
    "import_tool": "spark",
    "etl_engine": "spark",
}
DEFAULTED_COLUMNS = (
    "include_in_airflow, validate_import, validationMethod, validate_source,"
    " validate_diff_allowed, validationCustomQueryValidateImportTable,"
    " incr_validation_method, mappers, soft_delete_during_merge,"
    " sqoop_use_generated_sql, sqoop_allow_text_splitter, force_string,"
    " invalidate_impala, mergeCompactionMethod, create_foreign_keys, copy_slave"
)


def test_update_import_table_creates_a_table_with_defaults(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    response = client.post(
        "/import/table/salesdb/orders", json=WRITE_MINIMAL, headers=auth_headers
    )

    assert response.status_code == 200
    row = db_connection.execute(
        sa.text(f"SELECT {DEFAULTED_COLUMNS} FROM import_tables")
    ).one()
    assert tuple(row) == (
        1,
        1,
        "rowCount",
        "query",
        -1,
        1,
        "full",
        -1,
        0,
        -1,
        0,
        -1,
        -1,
        "default",
        -1,
        0,
    )


WRITE_FULL = WRITE_MINIMAL | {
    "import_phase_type": "incr",
    "etl_phase_type": "merge",
    "import_tool": "sqoop",
    "last_update_from_source": "2026-01-15T09:00:00+00:00",
    "sql_where_addition": "a = 1",
    "nomerge_ingestion_sql_addition": "b = 2",
    "include_in_airflow": False,
    "airflow_priority": 5,
    "validate_import": False,
    "validation_method": "customQuery",
    "validate_source": "sqoop",
    "validate_diff_allowed": 7,
    "validation_custom_query_source_sql": "select 1",
    "validation_custom_query_hive_sql": "select 2",
    "validation_custom_query_validate_import_table": False,
    "sql_sessions": 3,
    "soft_delete_during_merge": True,
    "incr_mode": "append",
    "incr_column": "id",
    "incr_validation_method": "incr",
    "pk_column_override": "id",
    "pk_column_override_mergeonly": "id2",
    "hive_container_size": 2048,
    "split_count": 4,
    "spark_executor_memory": "2g",
    "spark_executors": 3,
    "split_by_column": "id",
    "sqoop_custom_query": "select x",
    "sqoop_options": "--opt",
    "sqoop_use_generated_sql": False,
    "allow_text_splitter": True,
    "force_string": 1,
    "comment": "the orders",
    "datalake_source": "sales",
    "operator_notes": "notes",
    "copy_slave": True,
    "create_foreign_keys": 0,
    "invalidate_impala": 1,
    "custom_max_query": "select max(x)",
    "merge_compaction_method": "minor",
    "source_table_type": "view",
    "import_database": "imp_db",
    "import_table": "imp_tbl",
    "history_database": "hist_db",
    "history_table": "hist_tbl",
}
WRITTEN_COLUMNS = (
    "dbalias, source_schema, source_table, import_phase_type, etl_phase_type,"
    " import_tool, etl_engine, last_update_from_source, sqoop_sql_where_addition,"
    " nomerge_ingestion_sql_addition, include_in_airflow, airflow_priority,"
    " validate_import, validationMethod, validate_source, validate_diff_allowed,"
    " validationCustomQuerySourceSQL, validationCustomQueryHiveSQL,"
    " validationCustomQueryValidateImportTable, mappers, soft_delete_during_merge,"
    " incr_mode, incr_column, incr_validation_method, pk_column_override,"
    " pk_column_override_mergeonly, hive_merge_heap, hive_split_count,"
    " spark_executor_memory, spark_executors, split_by_column, sqoop_query,"
    " sqoop_options, sqoop_use_generated_sql, sqoop_allow_text_splitter,"
    " force_string, comment, datalake_source, operator_notes, copy_slave,"
    " create_foreign_keys, invalidate_impala, custom_max_query,"
    " mergeCompactionMethod, sourceTableType, import_database, import_table,"
    " history_database, history_table"
)


def test_update_import_table_replaces_every_field_of_an_existing_table(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_table(db_connection, operator_notes="old", sqoop_last_rows=10)

    response = client.post(
        "/import/table/salesdb/orders", json=WRITE_FULL, headers=auth_headers
    )

    assert response.status_code == 200
    row = db_connection.execute(
        sa.text(f"SELECT {WRITTEN_COLUMNS}, sqoop_last_rows FROM import_tables")
    ).one()
    assert tuple(row) == (
        "src_conn",
        "src",
        "orders",
        "incr",
        "merge",
        "sqoop",
        "spark",
        datetime(2026, 1, 15, 9, 0),
        "a = 1",
        "b = 2",
        0,
        5,
        0,
        "customQuery",
        "sqoop",
        7,
        "select 1",
        "select 2",
        0,
        3,
        1,
        "append",
        "id",
        "incr",
        "id",
        "id2",
        2048,
        4,
        "2g",
        3,
        "id",
        "select x",
        "--opt",
        0,
        1,
        1,
        "the orders",
        "sales",
        "notes",
        1,
        0,
        1,
        "select max(x)",
        "minor",
        "view",
        "imp_db",
        "imp_tbl",
        "hist_db",
        "hist_tbl",
        10,
    )


def _write_column(name: str, order: int, **values: object) -> dict[str, object]:
    return {
        "column_name": name,
        "column_order": order,
        "source_column_name": name.upper(),
        "column_type": "int",
        "source_column_type": "int(11)",
        "force_string": -1,
        "include_in_import": True,
        "last_update_from_source": "2026-01-15T09:00:00+00:00",
        "anonymization_function": "None",
        **values,
    }


def test_update_import_table_updates_known_columns_and_adds_new_ones(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    table_id = _add_table(db_connection)
    _add_column(db_connection, table_id, "id", 1)
    body = WRITE_MINIMAL | {
        "columns": [
            _write_column(
                "id",
                1,
                column_name_override=" ",
                column_type_override="bigint",
                source_primary_key=1,
                comment="the key",
            ),
            _write_column(
                "note",
                2,
                column_type="string",
                source_database_type="mysql",
                column_name_override="remark",
                column_type_override="",
                sqoop_column_type="String",
                sqoop_column_type_override="Integer",
                force_string=1,
                include_in_import=False,
                operator_notes="notes",
                anonymization_function="Hash",
            ),
        ]
    }

    response = client.post(
        "/import/table/salesdb/orders", json=body, headers=auth_headers
    )

    assert response.status_code == 200
    rows = db_connection.execute(
        sa.text(
            "SELECT table_id, hive_db, hive_table, column_name, column_order,"
            " source_column_name, column_type, source_column_type,"
            " source_database_type, column_name_override, column_type_override,"
            " sqoop_column_type, sqoop_column_type_override, force_string,"
            " include_in_import, source_primary_key, last_update_from_source,"
            " comment, operator_notes, anonymization_function"
            " FROM import_columns ORDER BY column_order"
        )
    )
    synced = datetime(2026, 1, 15, 9, 0)
    assert [tuple(row) for row in rows] == [
        (
            table_id,
            "salesdb",
            "orders",
            "id",
            1,
            "ID",
            "int",
            "int(11)",
            None,
            None,
            "bigint",
            None,
            None,
            -1,
            1,
            1,
            synced,
            "the key",
            None,
            "None",
        ),
        (
            table_id,
            "salesdb",
            "orders",
            "note",
            2,
            "NOTE",
            "string",
            "int(11)",
            "mysql",
            "remark",
            None,
            "String",
            "Integer",
            1,
            0,
            None,
            synced,
            None,
            "notes",
            "Hash",
        ),
    ]


def test_get_import_table_details_of_unknown_table_returns_404_and_ends_its_transaction(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    response = client.get("/import/table/salesdb/nope", headers=auth_headers)

    # An open transaction on the table would make the TRUNCATE wait.
    db_connection.execute(
        sa.text(
            "SET STATEMENT lock_wait_timeout = 2, foreign_key_checks = 0 "
            "FOR TRUNCATE TABLE import_tables"
        )
    )
    assert response.status_code == 404


@pytest.mark.parametrize(
    "body",
    [
        WRITE_MINIMAL | {"last_update_from_source": "yesterday"},
        WRITE_MINIMAL | {"last_update_from_source": "2026-06-01 12:00:00"},
        WRITE_MINIMAL
        | {"columns": [_write_column("id", 1, last_update_from_source="yesterday")]},
    ],
)
def test_update_import_table_with_an_invalid_time_returns_400_and_saves_nothing(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    body: dict[str, object],
) -> None:
    response = client.post(
        "/import/table/salesdb/orders", json=body, headers=auth_headers
    )

    assert (response.status_code, response.json()) == (
        400,
        "Invalid value for last_update_from_source",
    )
    assert _tables(db_connection) == []


def test_update_import_table_with_an_invalid_column_saves_nothing(
    rest_server: ModuleType, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    body = WRITE_MINIMAL | {
        "columns": [
            _write_column("id", 1),
            # The latin1 column cannot store this character, so the database
            # refuses the second column after the table row is written.
            _write_column("note", 2, comment="\u4e2d"),
        ]
    }

    with TestClient(rest_server.app, raise_server_exceptions=False) as client:
        response = client.post(
            "/import/table/salesdb/orders", json=body, headers=auth_headers
        )

    assert response.status_code == 422
    assert _tables(db_connection) == []
    assert (
        db_connection.execute(
            sa.text("SELECT COUNT(*) FROM import_columns")
        ).scalar_one()
        == 0
    )


def test_details_read_a_zero_date_as_none(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="src_conn", jdbc_url="x")
    _add_table(db_connection)
    # Outside strict mode, MariaDB stores an invalid DATETIME as zero.
    for update in (
        "jdbc_connections SET atlas_last_discovery = '0000-00-00 00:00:00'",
        "import_tables SET copy_finished = '0000-00-00 00:00:00'",
    ):
        db_connection.execute(
            sa.text(f"SET STATEMENT sql_mode = '' FOR UPDATE {update}")
        )

    connection = client.get("/connection/src_conn", headers=auth_headers)
    table = client.get(
        "/import/table/salesdb/orders?include_columns=false", headers=auth_headers
    )

    assert connection.json()["atlas_last_discovery"] is None
    assert table.json()["copy_finished"] is None


@pytest.mark.parametrize(
    "column",
    [
        "import_phase_type",
        "etl_phase_type",
        "validate_source",
        "incr_validation_method",
    ],
)
def test_details_read_an_unset_choice_as_none(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    column: str,
) -> None:
    _add_table(db_connection, **{column: None})

    response = client.get("/import/table/salesdb/orders", headers=auth_headers)

    assert response.status_code == 200
    assert response.json()[column] is None


def _add_export_table(
    conn: sa.Connection,
    dbalias: str = "tgt_conn",
    target_table: str = "orders",
    /,
    **values: object,
) -> int:
    insert_row(
        conn,
        "export_tables",
        **{
            "dbalias": dbalias,
            "target_schema": "tgt",
            "target_table": target_table,
            "hive_db": "salesdb",
            "hive_table": target_table,
            **values,
        },
    )
    table_id: int = conn.execute(
        sa.text(
            "SELECT table_id FROM export_tables"
            " WHERE dbalias = :dbalias AND target_table = :target_table"
        ),
        {"dbalias": dbalias, "target_table": target_table},
    ).scalar_one()
    return table_id


def _export_tables(conn: sa.Connection) -> list[tuple[str, str, str]]:
    query = (
        "SELECT dbalias, target_schema, target_table FROM export_tables"
        " ORDER BY dbalias, target_schema, target_table"
    )
    return [(row[0], row[1], row[2]) for row in conn.execute(sa.text(query))]


def _add_export_search_tables(conn: sa.Connection) -> None:
    for dbalias in ("tgt_conn", "hr_conn"):
        insert_row(conn, "jdbc_connections", dbalias=dbalias, jdbc_url="x")
    _add_export_table(conn, "tgt_conn", "orders")
    _add_export_table(conn, "tgt_conn", "lines", export_type="incr")
    _add_export_table(
        conn,
        "hr_conn",
        "staff",
        hive_db="hrdb",
        export_tool="sqoop",
        include_in_airflow=0,
        operator_notes="hr team",
    )


def test_get_export_connections_summarises_each_connection(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    _add_export_table(
        db_connection,
        "tgt_conn",
        "orders",
        last_update_from_hive="2026-01-15 09:00:00",
        sqoop_last_rows=10,
    )
    _add_export_table(
        db_connection,
        "tgt_conn",
        "lines",
        last_update_from_hive="2026-01-16 09:00:00",
        sqoop_last_rows=5,
    )

    response = client.get("/export/connection", headers=auth_headers)

    assert response.status_code == 200
    assert response.json() == [
        {
            "name": "tgt_conn",
            "tables": 2,
            "last_export": "2026-01-16T09:00:00+00:00",
            "last_rows": 15,
        }
    ]
    assert response.headers["content-rows"] == "1"


@pytest.mark.parametrize(
    ("search", "expected"),
    [
        ({"connection": "tgt_conn"}, [("tgt_conn", "lines"), ("tgt_conn", "orders")]),
        ({"connection": "tgt*"}, [("tgt_conn", "lines"), ("tgt_conn", "orders")]),
        ({"target_table": "%e%"}, [("tgt_conn", "lines"), ("tgt_conn", "orders")]),
        ({"export_type": "incr"}, [("tgt_conn", "lines")]),
        ({"database": "hrdb", "table": "*"}, [("hr_conn", "staff")]),
        ({"include_in_airflow": False}, [("hr_conn", "staff")]),
        (
            {
                "connection": "hr_conn",
                "target_schema": "tgt",
                "target_table": "staff",
                "database": "hrdb",
                "table": "staff",
                "export_type": "full",
                "export_tool": "sqoop",
                "include_in_airflow": False,
                "operator_notes": "hr*",
            },
            [("hr_conn", "staff")],
        ),
        (
            {"connection": ""},
            [("hr_conn", "staff"), ("tgt_conn", "lines"), ("tgt_conn", "orders")],
        ),
    ],
)
def test_search_export_tables_filters_by_value_or_wildcard(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    search: dict[str, object],
    expected: list[tuple[str, str]],
) -> None:
    _add_export_search_tables(db_connection)

    response = client.post("/export/search", json=search, headers=auth_headers)

    assert response.status_code == 200
    found = sorted((t["connection"], t["target_table"]) for t in response.json())
    assert found == expected
    assert response.headers["content-total-rows"] == str(len(expected))


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("/export/table/tgt_conn", [("tgt_conn", "lines"), ("tgt_conn", "orders")]),
        ("/export/table/hr_conn/tgt", [("hr_conn", "staff")]),
        ("/export/table/hr_conn/other", []),
    ],
)
def test_get_export_tables_lists_the_tables_of_a_connection_and_schema(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    path: str,
    expected: list[tuple[str, str]],
) -> None:
    _add_export_search_tables(db_connection)

    response = client.get(path, headers=auth_headers)

    assert response.status_code == 200
    found = sorted((t["connection"], t["target_table"]) for t in response.json())
    assert found == expected


def test_search_export_tables_returns_the_list_fields(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    _add_export_table(
        db_connection,
        export_tool="sqoop",
        last_update_from_hive="2026-01-15 09:00:00",
        operator_notes="notes",
    )

    response = client.post(
        "/export/search", json={"connection": "tgt_conn"}, headers=auth_headers
    )

    assert response.json() == [
        {
            "connection": "tgt_conn",
            "target_schema": "tgt",
            "target_table": "orders",
            "database": "salesdb",
            "table": "orders",
            "export_type": "full",
            "export_tool": "sqoop",
            "last_update_from_hive": "2026-01-15T09:00:00+00:00",
            "include_in_airflow": True,
            "operator_notes": "notes",
        }
    ]


EXPORT_DETAILS_ROW = {
    "export_type": "incr",
    "export_tool": "sqoop",
    "last_update_from_hive": "2026-01-15 09:00:00",
    "sql_where_addition": "a = 1",
    "include_in_airflow": 0,
    "airflow_priority": 5,
    "forceCreateTempTable": 1,
    "validate_export": 0,
    "validationMethod": "customQuery",
    "validationCustomQueryHiveSQL": "select 1",
    "validationCustomQueryTargetSQL": "select 2",
    "uppercase_columns": 1,
    "truncate_target": 0,
    "mappers": 3,
    "hive_rowcount": 10,
    "target_rowcount": 9,
    "validationCustomQueryHiveValue": "[1]",
    "validationCustomQueryTargetValue": "[2]",
    "incr_column": "id",
    "incr_validation_method": "incr",
    "incr_minvalue": "1",
    "incr_maxvalue": "5",
    "incr_minvalue_pending": "5",
    "incr_maxvalue_pending": "9",
    "sqoop_options": "--opt",
    "sqoop_last_size": 1000,
    "sqoop_last_rows": 10,
    "sqoop_last_mappers": 2,
    "sqoop_last_execution": 1700000000,
    "hive_javaheap": 2048,
    "create_target_table_sql": "create table x",
    "operator_notes": "notes",
}

EXPORT_DETAILS = {
    "connection": "tgt_conn",
    "target_schema": "tgt",
    "target_table": "orders",
    "export_type": "incr",
    "export_tool": "sqoop",
    "database": "salesdb",
    "table": "orders",
    "last_update_from_hive": "2026-01-15T09:00:00+00:00",
    "sql_where_addition": "a = 1",
    "include_in_airflow": False,
    "airflow_priority": 5,
    "force_create_temp_table": True,
    "validate_export": False,
    "validation_method": "customQuery",
    "validation_custom_query_hive_sql": "select 1",
    "validation_custom_query_target_sql": "select 2",
    "uppercase_columns": 1,
    "truncate_target": False,
    "sql_sessions": 3,
    "table_rowcount": 10,
    "target_rowcount": 9,
    "validation_custom_query_hive_value": "[1]",
    "validation_custom_query_target_value": "[2]",
    "incr_column": "id",
    "incr_validation_method": "incr",
    "incr_minvalue": "1",
    "incr_maxvalue": "5",
    "incr_minvalue_pending": "5",
    "incr_maxvalue_pending": "9",
    "sqoop_options": "--opt",
    "last_size": 1000,
    "last_rows": 10,
    "last_sql_sessions": 2,
    "last_execution": 1700000000,
    "hive_container_size": 2048,
    "create_target_table_sql": "create table x",
    "operator_notes": "notes",
    "columns": [],
}


def test_get_export_table_details_returns_every_field(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    _add_export_table(db_connection, **EXPORT_DETAILS_ROW)

    response = client.get(
        "/export/table/tgt_conn/tgt/orders?include_columns=false", headers=auth_headers
    )

    assert response.status_code == 200
    assert response.json() == EXPORT_DETAILS


def _add_export_column(
    conn: sa.Connection, table_id: int, name: str, order: int | None, **values: object
) -> None:
    insert_row(
        conn,
        "export_columns",
        **{
            "table_id": table_id,
            "column_name": name,
            "column_type": "int",
            "column_order": order,
            "last_update_from_hive": "2026-01-15 09:00:00",
            **values,
        },
    )


def _export_read_column(
    name: str, order: int | None, **values: object
) -> dict[str, object]:
    return {
        "column_name": name,
        "column_type": "int",
        "column_order": order,
        "target_column_name": None,
        "target_column_type": None,
        "last_update_from_hive": "2026-01-15T09:00:00+00:00",
        "include_in_export": True,
        "comment": None,
        "operator_notes": None,
        **values,
    }


def test_get_export_table_details_includes_every_stored_column(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    table_id = _add_export_table(db_connection)
    _add_export_column(
        db_connection,
        table_id,
        "note",
        1,
        column_type=None,
        target_column_name="NOTE",
        target_column_type="varchar(60)",
        include_in_export=0,
        comment="free text",
        operator_notes="notes",
    )
    _add_export_column(
        db_connection, table_id, "id", 0, last_update_from_hive="2025-12-01 09:00:00"
    )
    _add_export_column(db_connection, table_id, "unordered", None)

    response = client.get("/export/table/tgt_conn/tgt/orders", headers=auth_headers)

    assert response.json()["columns"] == [
        _export_read_column(
            "note",
            2,
            column_type="unknown",
            target_column_name="NOTE",
            target_column_type="varchar(60)",
            include_in_export=False,
            comment="free text",
            operator_notes="notes",
        ),
        _export_read_column("id", 1, last_update_from_hive="2025-12-01T09:00:00+00:00"),
        _export_read_column("unordered", None),
    ]


@pytest.mark.parametrize(
    ("table", "status_code", "remaining"),
    [
        ("orders", 200, [("hr_conn", "tgt", "staff"), ("tgt_conn", "tgt", "lines")]),
        (
            "nope",
            404,
            [
                ("hr_conn", "tgt", "staff"),
                ("tgt_conn", "tgt", "lines"),
                ("tgt_conn", "tgt", "orders"),
            ],
        ),
    ],
)
def test_delete_export_table_removes_it_or_returns_404_when_unknown(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    table: str,
    status_code: int,
    remaining: list[tuple[str, str, str]],
) -> None:
    _add_export_search_tables(db_connection)

    response = client.delete(
        f"/export/table/tgt_conn/tgt/{table}", headers=auth_headers
    )

    assert response.status_code == status_code
    assert _export_tables(db_connection) == remaining


def test_delete_export_table_removes_its_columns(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    table_id = _add_export_table(db_connection)
    _add_export_column(db_connection, table_id, "id", 0)

    client.delete("/export/table/tgt_conn/tgt/orders", headers=auth_headers)

    count = db_connection.execute(sa.text("SELECT COUNT(*) FROM export_columns"))
    assert count.scalar_one() == 0


def test_bulk_delete_of_export_tables_removes_the_listed_tables(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_export_search_tables(db_connection)

    response = client.request(
        "DELETE",
        "/export/table",
        json=[
            {
                "connection": "tgt_conn",
                "target_schema": "tgt",
                "target_table": "orders",
            },
            {"connection": "hr_conn", "target_schema": "tgt", "target_table": "staff"},
            {"connection": "tgt_conn", "target_schema": "tgt", "target_table": "nope"},
        ],
        headers=auth_headers,
    )

    assert response.status_code == 200
    assert _export_tables(db_connection) == [("tgt_conn", "tgt", "lines")]


@pytest.mark.parametrize(
    ("method", "body"), [("DELETE", []), ("POST", {"export_tables": []})]
)
def test_bulk_change_of_export_tables_without_tables_returns_422(
    client: TestClient,
    auth_headers: dict[str, str],
    method: str,
    body: object,
) -> None:
    response = client.request(method, "/export/table", json=body, headers=auth_headers)

    assert response.status_code == 422


def test_bulk_update_of_export_tables_changes_only_the_given_fields(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_export_search_tables(db_connection)

    response = client.post(
        "/export/table",
        json={
            "export_tool": "sqoop",
            "operator_notes": "moved",
            "export_tables": [
                {
                    "connection": "tgt_conn",
                    "target_schema": "tgt",
                    "target_table": "orders",
                },
                {
                    "connection": "hr_conn",
                    "target_schema": "tgt",
                    "target_table": "staff",
                },
            ],
        },
        headers=auth_headers,
    )

    assert response.status_code == 200
    rows = db_connection.execute(
        sa.text(
            "SELECT dbalias, target_table, export_type, export_tool,"
            " include_in_airflow, operator_notes FROM export_tables"
            " ORDER BY dbalias, target_table"
        )
    )
    assert [tuple(row) for row in rows] == [
        ("hr_conn", "staff", "full", "sqoop", 0, "moved"),
        ("tgt_conn", "lines", "incr", "spark", 1, None),
        ("tgt_conn", "orders", "full", "sqoop", 1, "moved"),
    ]


def test_bulk_update_of_export_tables_sets_every_field_it_accepts(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    _add_export_table(db_connection)

    response = client.post(
        "/export/table",
        json={
            "export_type": "incr",
            "export_tool": "sqoop",
            "include_in_airflow": False,
            "operator_notes": "moved",
            "export_tables": [
                {
                    "connection": "tgt_conn",
                    "target_schema": "tgt",
                    "target_table": "orders",
                }
            ],
        },
        headers=auth_headers,
    )

    assert response.status_code == 200
    row = db_connection.execute(
        sa.text(
            "SELECT export_type, export_tool, include_in_airflow, operator_notes"
            " FROM export_tables"
        )
    ).one()
    assert tuple(row) == ("incr", "sqoop", 0, "moved")


EXPORT_WRITE_MINIMAL = {
    "export_type": "full",
    "export_tool": "spark",
    "database": "salesdb",
    "table": "orders",
}
EXPORT_DEFAULTED_COLUMNS = (
    "include_in_airflow, forceCreateTempTable, validate_export, validationMethod,"
    " uppercase_columns, truncate_target, mappers, incr_validation_method"
)


@pytest.mark.parametrize(
    ("path", "body", "field"),
    [
        ("/import/table/salesdb/orders", WRITE_MINIMAL, "import_phase_type"),
        ("/import/table/salesdb/orders", WRITE_MINIMAL, "merge_compaction_method"),
        ("/export/table/tgt_conn/tgt/orders", EXPORT_WRITE_MINIMAL, "export_type"),
    ],
)
def test_update_table_with_an_unknown_choice_returns_422_and_saves_nothing(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    path: str,
    body: dict[str, object],
    field: str,
) -> None:
    response = client.post(path, json=body | {field: "unknown"}, headers=auth_headers)

    assert response.status_code == 422
    assert _tables(db_connection) == []
    assert _export_tables(db_connection) == []


@pytest.mark.parametrize(
    ("path", "body"),
    [
        (
            "/import/table/salesdb/orders",
            WRITE_MINIMAL
            | {"columns": [_write_column("id", 1, anonymization_function="unknown")]},
        ),
        (
            "/airflow/dags/custom/dag_a",
            {
                "name": "dag_a",
                "tasks": [
                    {
                        "name": "prepare",
                        "type": "shell script",
                        "placement": "unknown",
                        "include_in_airflow": True,
                    }
                ],
            },
        ),
        (
            "/connection/generate_jdbc_connection_string",
            {
                "database_type": "unknown",
                "version": "default",
                "hostname": "db",
                "database": "sales",
            },
        ),
    ],
)
def test_request_with_an_unknown_nested_choice_returns_422(
    client: TestClient, auth_headers: dict[str, str], path: str, body: dict[str, object]
) -> None:
    response = client.post(path, json=body, headers=auth_headers)

    assert response.status_code == 422


@pytest.mark.parametrize(
    ("path", "body"),
    [
        ("/import/table/salesdb/orders", WRITE_MINIMAL | {"importPhaseType": "full"}),
        (
            "/import/table/salesdb/orders",
            WRITE_MINIMAL | {"columns": [_write_column("id", 1) | {"columnType": "x"}]},
        ),
        (
            "/export/table/tgt_conn/tgt/orders",
            EXPORT_WRITE_MINIMAL | {"exportType": "full"},
        ),
        ("/airflow/dags/custom/dag_a", {"name": "dag_a", "scheduleInterval": "@daily"}),
    ],
)
def test_request_with_an_unknown_field_returns_422_and_saves_nothing(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    path: str,
    body: dict[str, object],
) -> None:
    response = client.post(path, json=body, headers=auth_headers)

    assert response.status_code == 422
    assert _tables(db_connection) == []
    assert _export_tables(db_connection) == []
    assert (
        db_connection.execute(
            sa.text("SELECT COUNT(*) FROM airflow_custom_dags")
        ).scalar_one()
        == 0
    )


@pytest.mark.parametrize(
    ("path", "body"),
    [
        ("/import/table/salesdb/orders", WRITE_MINIMAL | {"source_table": "x" * 257}),
        ("/import/table/salesdb/orders", WRITE_MINIMAL | {"sql_sessions": 128}),
        (
            "/import/table/salesdb/orders",
            WRITE_MINIMAL | {"validate_diff_allowed": 2**63},
        ),
        (
            "/export/table/tgt_conn/tgt/orders",
            EXPORT_WRITE_MINIMAL | {"table": "x" * 257},
        ),
        ("/connection", {"name": "x" * 257, "connection_string": MYSQL_URL}),
        (f"/import/table/{'x' * 257}/orders", WRITE_MINIMAL),
        (f"/export/table/tgt_conn/{'x' * 257}/orders", EXPORT_WRITE_MINIMAL),
        (f"/airflow/dags/custom/{'x' * 65}", {"name": "dag_a"}),
        (
            "/import/table/salesdb/orders",
            WRITE_MINIMAL | {"operator_notes": "x" * 2**16},
        ),
        (
            "/airflow/dags/export/dag_a",
            {"name": "dag_a", "filter_connection": "x" * 257},
        ),
        (
            "/airflow/dags/custom/dag_a",
            {
                "name": "dag_a",
                "tasks": [
                    {
                        "name": "x" * 65,
                        "type": "shell script",
                        "placement": "after main",
                        "include_in_airflow": True,
                    }
                ],
            },
        ),
        (
            "/airflow/dags/custom/dag_a",
            {"name": "dag_a", "schedule_interval": "x" * 129},
        ),
    ],
)
def test_request_with_a_value_beyond_its_column_returns_422_and_saves_nothing(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    path: str,
    body: dict[str, object],
) -> None:
    response = client.post(path, json=body, headers=auth_headers)

    assert response.status_code == 422
    assert _tables(db_connection) == []
    assert _export_tables(db_connection) == []
    for table in ("jdbc_connections", "airflow_custom_dags"):
        count = db_connection.execute(sa.text(f"SELECT COUNT(*) FROM {table}"))
        assert count.scalar_one() == 0


@pytest.mark.parametrize(
    ("path", "body"),
    [
        ("/import/table", {"import_tables": [{"database": "db", "table": "t"}]}),
        (
            "/import/table",
            {
                "import_tables": [{"database": "db", "table": "t"}],
                "include_in_airflow": None,
            },
        ),
        (
            "/export/table",
            {
                "export_tables": [
                    {"connection": "c", "target_schema": "s", "target_table": "t"}
                ]
            },
        ),
        (
            "/export/table",
            {
                "export_tables": [
                    {"connection": "c", "target_schema": "s", "target_table": "t"}
                ],
                "export_type": None,
            },
        ),
        ("/airflow/dags/custom", {"dags": [{"name": "dag_a"}]}),
        (
            "/airflow/dags/custom",
            {"dags": [{"name": "dag_a"}], "schedule_interval": None},
        ),
    ],
)
def test_bulk_update_without_a_valid_change_returns_422(
    client: TestClient, auth_headers: dict[str, str], path: str, body: dict[str, object]
) -> None:
    response = client.post(path, json=body, headers=auth_headers)

    assert response.status_code == 422


CANNOT_STORE = "A value cannot be stored in the configuration database"
CANNOT_COMPARE = "A value has characters the configuration database cannot store"


@pytest.mark.parametrize(
    ("method", "path", "body", "detail"),
    [
        (
            "post",
            "/import/table/salesdb/orders",
            WRITE_MINIMAL | {"source_table": NOT_LATIN1},
            CANNOT_STORE,
        ),
        ("post", f"/import/table/salesdb/{NOT_LATIN1}", WRITE_MINIMAL, CANNOT_STORE),
        (
            "post",
            "/connection",
            {
                "name": "sales_mysql",
                "connection_string": "jdbc:mysql://h:3306/d",
                "description": NOT_LATIN1,
            },
            CANNOT_STORE,
        ),
        ("post", f"/users/{USERNAME}/update", {"fullname": NOT_LATIN1}, CANNOT_STORE),
        (
            "post",
            "/config/update_config",
            {"airflow_dag_file_group": NOT_LATIN1},
            CANNOT_STORE,
        ),
        (
            "post",
            "/airflow/dags/custom/dag_a",
            {"name": "dag_a", "operator_notes": NOT_LATIN1},
            CANNOT_STORE,
        ),
        ("post", "/import/search", {"table": NOT_LATIN1}, CANNOT_COMPARE),
        ("get", f"/import/table/salesdb/{NOT_LATIN1}", None, CANNOT_COMPARE),
        ("get", f"/connection/{NOT_LATIN1}", None, CANNOT_COMPARE),
    ],
    ids=[
        "import save",
        "import save path",
        "connection save",
        "user update",
        "configuration",
        "custom DAG save",
        "import search",
        "import table read",
        "connection read",
    ],
)
def test_request_with_text_latin1_cannot_store_returns_422(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    method: str,
    path: str,
    body: dict[str, object] | None,
    detail: str,
) -> None:
    response = client.request(method, path, json=body, headers=auth_headers)

    assert response.status_code == 422
    assert response.json() == {"detail": detail}
    assert _tables(db_connection) == []
    for table in ("jdbc_connections", "airflow_custom_dags"):
        count = db_connection.execute(sa.text(f"SELECT COUNT(*) FROM {table}"))
        assert count.scalar_one() == 0


def test_login_with_a_name_latin1_cannot_store_returns_422(
    rest_server: ModuleType,
) -> None:
    with TestClient(rest_server.app) as client:
        response = client.post(
            "/oauth2/access_token", data={"username": NOT_LATIN1, "password": "x"}
        )

    assert response.status_code == 422


DISCOVERED_IMPORT = {
    "connection": "src_conn",
    "database": "salesdb",
    "source_schema": "src",
    "source_table": "orders",
    "table": "orders",
}
DISCOVERED_EXPORT = {
    "connection": "tgt_conn",
    "target_schema": "tgt",
    "target_table": "orders",
    "database": "salesdb",
    "table": "orders",
}


@pytest.mark.parametrize(
    ("path", "body", "stored"),
    [
        (
            "/import/discover/add",
            [DISCOVERED_IMPORT, DISCOVERED_IMPORT | {"table": "lines"}],
            "SELECT hive_db, hive_table FROM import_tables ORDER BY hive_table",
        ),
        (
            "/export/discover/add",
            [DISCOVERED_EXPORT, DISCOVERED_EXPORT | {"target_table": "lines"}],
            "SELECT dbalias, target_table FROM export_tables ORDER BY target_table",
        ),
    ],
    ids=["import", "export"],
)
def test_add_discovered_tables_stores_each_table(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    path: str,
    body: list[dict[str, str]],
    stored: str,
) -> None:
    response = client.post(path, json=body, headers=auth_headers)

    assert response.status_code == 200
    assert response.json() == {"result": "2 tables created"}
    assert len(db_connection.execute(sa.text(stored)).all()) == 2


@pytest.mark.parametrize(
    ("path", "body"),
    [
        (
            "/import/discover/add",
            [DISCOVERED_IMPORT, DISCOVERED_IMPORT | {"table": NOT_LATIN1}],
        ),
        (
            "/export/discover/add",
            [DISCOVERED_EXPORT, DISCOVERED_EXPORT | {"target_table": NOT_LATIN1}],
        ),
    ],
    ids=["import", "export"],
)
def test_add_discovered_tables_with_a_table_the_database_refuses_adds_none(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    path: str,
    body: list[dict[str, str]],
) -> None:
    response = client.post(path, json=body, headers=auth_headers)

    assert response.status_code == 422
    assert _tables(db_connection) == []
    assert _export_tables(db_connection) == []


@pytest.fixture(params=["connected", "connecting"])
def unreachable_database(
    request: pytest.FixtureRequest,
    rest_server: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[None]:
    # Port 1 refuses the connection: the configuration database went away
    # while the server runs, either behind its open session or before the
    # first one.
    engine = sa.create_engine(
        "mysql+pymysql://u:p@127.0.0.1:1/x", connect_args={"connect_timeout": 2}
    )
    calls = rest_server.db_calls
    if request.param == "connected":
        monkeypatch.setattr(calls, "config_db_session", sessionmaker(bind=engine))
    else:
        monkeypatch.setattr(calls, "config_db_session", None)
        monkeypatch.setattr(config_engine, "create", lambda echo=False: engine)
    yield
    engine.dispose()


@pytest.mark.parametrize("path", ["/connection", f"/users/{USERNAME}", "/import/db"])
def test_request_while_the_configuration_database_is_unreachable_returns_503(
    client: TestClient,
    auth_headers: dict[str, str],
    unreachable_database: None,
    path: str,
) -> None:
    response = client.get(path, headers=auth_headers)

    assert response.status_code == 503
    assert response.json() == {"detail": "The configuration database is not reachable"}


def test_login_while_the_configuration_database_is_unreachable_returns_503(
    client: TestClient, user: None, unreachable_database: None
) -> None:
    response = client.post(
        "/oauth2/access_token", data={"username": USERNAME, "password": PASSWORD}
    )

    assert response.status_code == 503


def test_update_export_table_creates_a_table_with_defaults(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")

    response = client.post(
        "/export/table/tgt_conn/tgt/orders",
        json=EXPORT_WRITE_MINIMAL,
        headers=auth_headers,
    )

    assert response.status_code == 200
    row = db_connection.execute(
        sa.text(
            "SELECT dbalias, target_schema, target_table, hive_db, hive_table,"
            f" export_type, export_tool, {EXPORT_DEFAULTED_COLUMNS} FROM export_tables"
        )
    ).one()
    assert tuple(row) == (
        "tgt_conn",
        "tgt",
        "orders",
        "salesdb",
        "orders",
        "full",
        "spark",
        1,
        0,
        1,
        "rowCount",
        -1,
        1,
        -1,
        "full",
    )


EXPORT_WRITE_FULL = EXPORT_WRITE_MINIMAL | {
    "export_type": "incr",
    "export_tool": "sqoop",
    "database": "otherdb",
    "table": "other",
    "last_update_from_hive": "2026-01-15T09:00:00+00:00",
    "sql_where_addition": "a = 1",
    "include_in_airflow": False,
    "airflow_priority": 5,
    "force_create_temp_table": True,
    "validate_export": False,
    "validation_method": "customQuery",
    "validation_custom_query_hive_sql": "select 1",
    "validation_custom_query_target_sql": "select 2",
    "uppercase_columns": 1,
    "truncate_target": False,
    "sql_sessions": 3,
    "incr_column": "id",
    "incr_validation_method": "incr",
    "sqoop_options": "--opt",
    "hive_container_size": 2048,
    "create_target_table_sql": "create table x",
    "operator_notes": "notes",
}
EXPORT_WRITTEN_COLUMNS = (
    "export_type, export_tool, hive_db, hive_table, last_update_from_hive,"
    " sql_where_addition, include_in_airflow, airflow_priority,"
    " forceCreateTempTable, validate_export, validationMethod,"
    " validationCustomQueryHiveSQL, validationCustomQueryTargetSQL,"
    " uppercase_columns, truncate_target, mappers, incr_column,"
    " incr_validation_method, sqoop_options, hive_javaheap,"
    " create_target_table_sql, operator_notes"
)


def test_update_export_table_replaces_every_field_of_an_existing_table(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    _add_export_table(db_connection, operator_notes="old", sqoop_last_rows=10)

    response = client.post(
        "/export/table/tgt_conn/tgt/orders",
        json=EXPORT_WRITE_FULL,
        headers=auth_headers,
    )

    assert response.status_code == 200
    row = db_connection.execute(
        sa.text(f"SELECT {EXPORT_WRITTEN_COLUMNS}, sqoop_last_rows FROM export_tables")
    ).one()
    assert tuple(row) == (
        "incr",
        "sqoop",
        "otherdb",
        "other",
        datetime(2026, 1, 15, 9, 0),
        "a = 1",
        0,
        5,
        1,
        0,
        "customQuery",
        "select 1",
        "select 2",
        1,
        0,
        3,
        "id",
        "incr",
        "--opt",
        2048,
        "create table x",
        "notes",
        10,
    )


def test_update_export_table_without_hive_time_clears_the_stored_time(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    _add_export_table(db_connection, last_update_from_hive="2026-01-15 09:00:00")

    response = client.post(
        "/export/table/tgt_conn/tgt/orders",
        json=EXPORT_WRITE_MINIMAL,
        headers=auth_headers,
    )

    assert response.status_code == 200
    stored = db_connection.execute(
        sa.text("SELECT last_update_from_hive FROM export_tables")
    )
    assert stored.scalar_one() is None


def _write_export_column(
    name: str, order: int | None, **values: object
) -> dict[str, object]:
    return {
        "column_name": name,
        "column_type": "int",
        "column_order": order,
        "include_in_export": True,
        "last_update_from_hive": "2026-01-15T09:00:00+00:00",
        **values,
    }


def test_update_export_table_updates_known_columns_and_adds_new_ones(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    table_id = _add_export_table(db_connection)
    _add_export_column(
        db_connection, table_id, "id", 0, target_column_name="OLD", hive_db="olddb"
    )
    _add_export_column(db_connection, table_id, "kept", 5)
    body = EXPORT_WRITE_MINIMAL | {
        "columns": [
            _write_export_column(
                "id",
                1,
                column_type="bigint",
                target_column_name=" ",
                target_column_type="",
                comment="the key",
            ),
            _write_export_column(
                "note",
                2,
                column_type="string",
                target_column_name="NOTE",
                target_column_type="varchar(60)",
                include_in_export=False,
                operator_notes="notes",
                last_update_from_hive="2026-01-16T09:00:00+00:00",
            ),
            _write_export_column("unordered", None),
        ]
    }

    response = client.post(
        "/export/table/tgt_conn/tgt/orders", json=body, headers=auth_headers
    )

    assert response.status_code == 200
    rows = db_connection.execute(
        sa.text(
            "SELECT table_id, column_name, column_type, column_order, hive_db,"
            " hive_table, target_column_name, target_column_type,"
            " last_update_from_hive, include_in_export, comment, operator_notes"
            " FROM export_columns ORDER BY column_name"
        )
    )
    synced = datetime(2026, 1, 15, 9, 0)
    assert [tuple(row) for row in rows] == [
        (table_id, "id", "bigint", 0, "salesdb", "orders", None, None, synced)
        + (1, "the key", None),
        (table_id, "kept", "int", 5, None, None, None, None, synced) + (1, None, None),
        (table_id, "note", "string", 1, "salesdb", "orders", "NOTE", "varchar(60)")
        + (datetime(2026, 1, 16, 9, 0), 0, None, "notes"),
        (table_id, "unordered", "int", None, "salesdb", "orders", None, None, synced)
        + (1, None, None),
    ]


def test_export_details_read_a_zero_date_as_none(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    table_id = _add_export_table(db_connection)
    _add_export_column(db_connection, table_id, "id", 0)
    # Outside strict mode, MariaDB stores an invalid DATETIME as zero.
    for table in ("export_tables", "export_columns"):
        db_connection.execute(
            sa.text(
                f"SET STATEMENT sql_mode = '' FOR UPDATE {table}"
                " SET last_update_from_hive = '0000-00-00 00:00:00'"
            )
        )

    response = client.get("/export/table/tgt_conn/tgt/orders", headers=auth_headers)

    details = response.json()
    stored = (
        details["last_update_from_hive"],
        details["columns"][0]["last_update_from_hive"],
    )
    assert stored == (None, None)


def test_get_export_table_details_of_unknown_table_returns_404_and_ends_its_transaction(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    response = client.get("/export/table/tgt_conn/tgt/nope", headers=auth_headers)

    # An open transaction on the table would make the TRUNCATE wait.
    db_connection.execute(
        sa.text(
            "SET STATEMENT lock_wait_timeout = 2, foreign_key_checks = 0 "
            "FOR TRUNCATE TABLE export_tables"
        )
    )
    assert response.status_code == 404


def test_get_export_connections_of_a_connection_never_exported_has_empty_last_export(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    _add_export_table(db_connection)

    response = client.get("/export/connection", headers=auth_headers)

    assert response.json() == [
        {"name": "tgt_conn", "tables": 1, "last_export": "", "last_rows": 0}
    ]


def test_update_export_table_with_an_invalid_column_changes_nothing(
    rest_server: ModuleType, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    _add_export_table(db_connection, operator_notes="old")
    body = EXPORT_WRITE_MINIMAL | {
        "operator_notes": "new",
        "columns": [
            _write_export_column("id", 1),
            # The latin1 column cannot store this character, so the database
            # refuses the second column after the table row is written.
            _write_export_column("note", 2, comment="\u4e2d"),
        ],
    }

    with TestClient(rest_server.app, raise_server_exceptions=False) as client:
        response = client.post(
            "/export/table/tgt_conn/tgt/orders", json=body, headers=auth_headers
        )

    assert response.status_code == 422
    notes = db_connection.execute(sa.text("SELECT operator_notes FROM export_tables"))
    assert notes.scalar_one() == "old"
    count = db_connection.execute(sa.text("SELECT COUNT(*) FROM export_columns"))
    assert count.scalar_one() == 0


@pytest.mark.parametrize(
    "column",
    [
        _write_export_column("id", 1, last_update_from_hive=None),
        _write_export_column("id", 1, last_update_from_hive=""),
        {
            key: value
            for key, value in _write_export_column("id", 1).items()
            if key != "last_update_from_hive"
        },
    ],
    ids=["null", "empty", "missing"],
)
def test_update_export_table_with_a_column_without_last_update_from_hive_returns_422(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    column: dict[str, object],
) -> None:
    insert_row(db_connection, "jdbc_connections", dbalias="tgt_conn", jdbc_url="x")
    body = EXPORT_WRITE_MINIMAL | {"columns": [column]}

    response = client.post(
        "/export/table/tgt_conn/tgt/orders", json=body, headers=auth_headers
    )

    assert response.status_code == 422
    assert _export_tables(db_connection) == []


AIRFLOW_URL = "http://airflow.example:8080"
DAG_TABLES = {
    "import": "airflow_import_dags",
    "export": "airflow_export_dags",
    "custom": "airflow_custom_dags",
}
DAG_FILTERS: dict[str, dict[str, object]] = {
    "import": {"filter_hive": "salesdb.*"},
    "export": {
        "filter_dbalias": "tgt_conn",
        "filter_target_schema": "tgt",
        "filter_target_table": "ord*",
    },
    "custom": {},
}
DAG_FILTER_FIELDS: dict[str, dict[str, object]] = {
    "import": {"filter_table": "salesdb.*"},
    "export": {
        "filter_connection": "tgt_conn",
        "filter_target_schema": "tgt",
        "filter_target_table": "ord*",
    },
    "custom": {},
}
DAG_KINDS = pytest.mark.parametrize("kind", ["import", "export", "custom"])
LISTED_DAG_ROW: dict[str, object] = {
    "schedule_interval": "03:00",
    "auto_regenerate_dag": 0,
    "operator_notes": "nightly",
    "sudo_user": "etl",
    "timezone": "Europe/Stockholm",
    "email": "ops@example.com",
    "email_on_failure": 1,
    "email_on_retries": 0,
    "sla_warning_time": "01:30:00",
    "concurrency": 4,
}
LISTED_DAG: dict[str, object] = {
    "name": "dag_a",
    "schedule_interval": "03:00",
    "auto_regenerate_dag": False,
    "airflow_link": f"{AIRFLOW_URL}/dags/dag_a",
    "operator_notes": "nightly",
    "sudo_user": "etl",
    "timezone": "Europe/Stockholm",
    "email": "ops@example.com",
    "email_on_failure": True,
    "email_on_retries": False,
    "sla_warning_time": "01:30:00",
    "concurrency": 4,
}


def _set_airflow_url(conn: sa.Connection) -> None:
    conn.execute(
        sa.text(
            "UPDATE configuration SET valueStr = :url WHERE configKey = 'airflow_url'"
        ),
        {"url": AIRFLOW_URL},
    )


def _add_airflow_dag(
    conn: sa.Connection, kind: str, name: str = "dag_a", /, **values: object
) -> None:
    insert_row(
        conn,
        DAG_TABLES[kind],
        dag_name=name,
        **({"schedule_interval": "None"} | DAG_FILTERS[kind] | values),
    )


def _add_airflow_task(conn: sa.Connection, dag: str, name: str) -> None:
    insert_row(
        conn,
        "airflow_tasks",
        dag_name=dag,
        task_name=name,
        task_type="shell script",
        placement="before main",
        task_config="/usr/bin/true",
    )


def _dag_names(conn: sa.Connection, kind: str) -> list[str]:
    return list(
        conn.execute(
            sa.text(f"SELECT dag_name FROM {DAG_TABLES[kind]} ORDER BY dag_name")
        ).scalars()
    )


def _task_names(conn: sa.Connection) -> list[tuple[str, str]]:
    return [
        (row[0], row[1])
        for row in conn.execute(
            sa.text(
                "SELECT dag_name, task_name FROM airflow_tasks "
                "ORDER BY dag_name, task_name"
            )
        )
    ]


def _dag_row(conn: sa.Connection, kind: str, *columns: str) -> tuple[object, ...]:
    return tuple(
        conn.execute(
            sa.text(f"SELECT {', '.join(columns)} FROM {DAG_TABLES[kind]}")
        ).one()
    )


@DAG_KINDS
def test_get_airflow_dags_lists_the_dags_of_one_type_by_name(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
) -> None:
    _set_airflow_url(db_connection)
    _add_airflow_dag(db_connection, kind, "dag_b")
    _add_airflow_dag(db_connection, kind, "dag_a", **LISTED_DAG_ROW)

    response = client.get(f"/airflow/dags/{kind}", headers=auth_headers)

    assert response.status_code == 200
    assert response.headers["content-rows"] == "2"
    dags = response.json()
    assert [dag["name"] for dag in dags] == ["dag_a", "dag_b"]
    assert dags[0] == LISTED_DAG | DAG_FILTER_FIELDS[kind]


DAG_DETAILS_ROW: dict[str, dict[str, object]] = {
    "import": {
        "finish_all_stage1_first": 1,
        "run_import_and_etl_separate": 0,
        "retries": 3,
        "retries_stage1": 2,
        "retries_stage2": 1,
        "pool_stage1": "pool_one",
        "pool_stage2": "pool_two",
        "metadata_import": 1,
        "retry_exponential_backoff": 1,
    },
    "export": {"retries": 3, "retry_exponential_backoff": 1},
    "custom": {"retries": 3, "retry_exponential_backoff": 1},
}
DAG_DETAILS: dict[str, dict[str, object]] = {
    "import": {
        "finish_all_stage1_first": True,
        "run_import_and_etl_separate": False,
        "retries": 3,
        "retries_stage1": 2,
        "retries_stage2": 1,
        "pool_stage1": "pool_one",
        "pool_stage2": "pool_two",
        "metadata_import": True,
        "retry_exponential_backoff": True,
    },
    "export": {"retries": 3, "retry_exponential_backoff": True},
    "custom": {"retries": 3, "retry_exponential_backoff": True},
}
LISTED_TASK = {
    "name": "prepare",
    "type": "shell script",
    "placement": "before main",
    "connection": None,
    "airflow_pool": None,
    "airflow_priority": None,
    "include_in_airflow": True,
    "task_dependency_downstream": None,
    "task_dependency_upstream": None,
    "task_config": "/usr/bin/true",
    "sensor_poke_interval": None,
    "sensor_timeout_minutes": None,
    "sensor_connection": None,
    "sensor_soft_fail": None,
    "sudo_user": None,
}


@DAG_KINDS
def test_get_airflow_dag_returns_every_field_and_its_tasks(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
) -> None:
    _set_airflow_url(db_connection)
    _add_airflow_dag(
        db_connection,
        kind,
        **LISTED_DAG_ROW,
        application_notes="app",
        airflow_notes="air",
        tags="nightly,sales",
        **DAG_DETAILS_ROW[kind],
    )
    _add_airflow_task(db_connection, "dag_a", "prepare")
    _add_airflow_task(db_connection, "other_dag", "unrelated")

    response = client.get(f"/airflow/dags/{kind}/dag_a", headers=auth_headers)

    assert response.status_code == 200
    expected = (
        LISTED_DAG
        | DAG_FILTER_FIELDS[kind]
        | {
            "application_notes": "app",
            "airflow_notes": "air",
            "tags": "nightly,sales",
            "tasks": [LISTED_TASK],
        }
        | DAG_DETAILS[kind]
    )
    assert response.json() == expected


def test_get_export_airflow_dag_without_retries_returns_five(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_airflow_dag(db_connection, "export")

    response = client.get("/airflow/dags/export/dag_a", headers=auth_headers)

    assert response.json()["retries"] == 5


@DAG_KINDS
@pytest.mark.parametrize(
    ("dag", "status_code", "remaining_dags", "remaining_tasks"),
    [
        ("dag_a", 200, ["dag_b"], [("dag_b", "load")]),
        ("nope", 404, ["dag_a", "dag_b"], [("dag_a", "prepare"), ("dag_b", "load")]),
    ],
    ids=["known", "unknown"],
)
def test_delete_airflow_dag_removes_it_and_its_tasks_or_returns_404(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
    dag: str,
    status_code: int,
    remaining_dags: list[str],
    remaining_tasks: list[tuple[str, str]],
) -> None:
    _add_airflow_dag(db_connection, kind, "dag_a")
    _add_airflow_dag(db_connection, kind, "dag_b")
    _add_airflow_task(db_connection, "dag_a", "prepare")
    _add_airflow_task(db_connection, "dag_b", "load")

    response = client.delete(f"/airflow/dags/{kind}/{dag}", headers=auth_headers)

    assert response.status_code == status_code
    assert _dag_names(db_connection, kind) == remaining_dags
    assert _task_names(db_connection) == remaining_tasks


@DAG_KINDS
def test_bulk_delete_of_airflow_dags_removes_the_listed_dags(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
) -> None:
    for name in ("dag_a", "dag_b", "dag_c"):
        _add_airflow_dag(db_connection, kind, name)

    response = client.request(
        "DELETE",
        f"/airflow/dags/{kind}",
        json=[{"name": "dag_a"}, {"name": "dag_c"}, {"name": "nope"}],
        headers=auth_headers,
    )

    assert response.status_code == 200
    assert response.json() == {"result": "Ok"}
    assert _dag_names(db_connection, kind) == ["dag_b"]


@DAG_KINDS
@pytest.mark.parametrize(("method", "body"), [("DELETE", []), ("POST", {"dags": []})])
def test_bulk_change_of_airflow_dags_without_dags_returns_422(
    client: TestClient,
    auth_headers: dict[str, str],
    kind: str,
    method: str,
    body: object,
) -> None:
    response = client.request(
        method, f"/airflow/dags/{kind}", json=body, headers=auth_headers
    )

    assert response.status_code == 422


@DAG_KINDS
def test_bulk_update_of_airflow_dags_changes_only_the_given_fields(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
) -> None:
    _add_airflow_dag(db_connection, kind, "dag_a", operator_notes="keep", concurrency=2)
    _add_airflow_dag(db_connection, kind, "dag_b", operator_notes="keep", concurrency=2)

    response = client.post(
        f"/airflow/dags/{kind}",
        json={"concurrency": 8, "dags": [{"name": "dag_a"}]},
        headers=auth_headers,
    )

    assert response.status_code == 200
    rows = db_connection.execute(
        sa.text(
            f"SELECT dag_name, operator_notes, concurrency FROM {DAG_TABLES[kind]} "
            "ORDER BY dag_name"
        )
    ).all()
    assert [tuple(row) for row in rows] == [
        ("dag_a", "keep", 8),
        ("dag_b", "keep", 2),
    ]


@DAG_KINDS
def test_bulk_update_of_airflow_dags_sets_every_field_it_accepts(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
) -> None:
    _add_airflow_dag(db_connection, kind)

    client.post(
        f"/airflow/dags/{kind}",
        json={
            "schedule_interval": "04:00",
            "auto_regenerate_dag": False,
            "operator_notes": "bulk",
            "sudo_user": "etl",
            "timezone": "UTC",
            "email": "ops@example.com",
            "email_on_failure": True,
            "email_on_retries": True,
            "sla_warning_time": "02:00:00",
            "concurrency": 6,
            "dags": [{"name": "dag_a"}],
        },
        headers=auth_headers,
    )

    assert _dag_row(
        db_connection,
        kind,
        "schedule_interval",
        "auto_regenerate_dag",
        "operator_notes",
        "sudo_user",
        "timezone",
        "email",
        "email_on_failure",
        "email_on_retries",
        "CAST(sla_warning_time AS CHAR)",
        "concurrency",
    ) == ("04:00", 0, "bulk", "etl", "UTC", "ops@example.com", 1, 1, "02:00:00", 6)


@DAG_KINDS
@pytest.mark.parametrize(("stored", "read"), [(1, True), (0, False), (2, False)])
def test_get_airflow_dag_reads_retry_exponential_backoff_as_a_boolean(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
    stored: int,
    read: bool,
) -> None:
    _add_airflow_dag(db_connection, kind, retry_exponential_backoff=stored)

    response = client.get(f"/airflow/dags/{kind}/dag_a", headers=auth_headers)

    assert response.status_code == 200
    assert response.json()["retry_exponential_backoff"] is read


@DAG_KINDS
@pytest.mark.parametrize("number", [2, -1])
def test_update_airflow_dag_with_retry_exponential_backoff_not_0_or_1_returns_422(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
    number: int,
) -> None:
    response = client.post(
        f"/airflow/dags/{kind}/dag_a",
        json={"name": "dag_a", "retry_exponential_backoff": number},
        headers=auth_headers,
    )

    assert response.status_code == 422
    assert _dag_names(db_connection, kind) == []


DAG_DEFAULTED_COLUMNS: dict[str, tuple[str, ...]] = {
    "import": (
        "schedule_interval",
        "filter_hive",
        "finish_all_stage1_first",
        "retries",
        "auto_regenerate_dag",
        "run_import_and_etl_separate",
        "metadata_import",
        "email_on_failure",
        "email_on_retries",
        "retry_exponential_backoff",
    ),
    "export": (
        "schedule_interval",
        "filter_dbalias",
        "retries",
        "auto_regenerate_dag",
        "email_on_failure",
        "email_on_retries",
        "retry_exponential_backoff",
    ),
    "custom": (
        "schedule_interval",
        "retries",
        "auto_regenerate_dag",
        "email_on_failure",
        "email_on_retries",
        "retry_exponential_backoff",
    ),
}
DAG_DEFAULTS: dict[str, tuple[object, ...]] = {
    "import": ("None", "", 0, 5, 1, 0, 0, 0, 0, 0),
    "export": ("None", "", 5, 1, 0, 0, 0),
    "custom": ("None", 0, 1, 0, 0, 0),
}


@DAG_KINDS
def test_update_airflow_dag_creates_a_dag_with_defaults(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
) -> None:
    response = client.post(
        f"/airflow/dags/{kind}/dag_a", json={"name": "dag_a"}, headers=auth_headers
    )

    assert response.status_code == 200
    assert response.json() == "ok"
    assert _dag_names(db_connection, kind) == ["dag_a"]
    assert (
        _dag_row(db_connection, kind, *DAG_DEFAULTED_COLUMNS[kind])
        == (DAG_DEFAULTS[kind])
    )


DAG_WRITE_FULL: dict[str, dict[str, object]] = {
    "import": {
        "filter_table": "salesdb.*",
        "finish_all_stage1_first": True,
        "run_import_and_etl_separate": True,
        "retries": 3,
        "retries_stage1": 2,
        "retries_stage2": 1,
        "pool_stage1": "pool_one",
        "pool_stage2": "pool_two",
        "metadata_import": True,
        "retry_exponential_backoff": True,
    },
    "export": {
        "filter_connection": "tgt_conn",
        "filter_target_schema": "tgt",
        "filter_target_table": "ord*",
        "retries": 3,
        "retry_exponential_backoff": True,
    },
    "custom": {"retries": 3, "retry_exponential_backoff": True},
}
DAG_WRITE_COMMON: dict[str, object] = {
    "name": "dag_a",
    "schedule_interval": "05:00",
    "operator_notes": "op",
    "application_notes": "app",
    "auto_regenerate_dag": False,
    "airflow_notes": "air",
    "sudo_user": "etl",
    "timezone": "UTC",
    "email": "ops@example.com",
    "email_on_failure": True,
    "email_on_retries": True,
    "tags": "t1",
    "sla_warning_time": "02:00:00",
    "concurrency": 6,
}
DAG_WRITTEN_COLUMNS: dict[str, tuple[str, ...]] = {
    "import": (
        "filter_hive",
        "finish_all_stage1_first",
        "run_import_and_etl_separate",
        "retries",
        "retries_stage1",
        "retries_stage2",
        "pool_stage1",
        "pool_stage2",
        "metadata_import",
        "retry_exponential_backoff",
    ),
    "export": (
        "filter_dbalias",
        "filter_target_schema",
        "filter_target_table",
        "retries",
        "retry_exponential_backoff",
    ),
    "custom": ("retries", "retry_exponential_backoff"),
}
DAG_WRITTEN: dict[str, tuple[object, ...]] = {
    "import": ("salesdb.*", 1, 1, 3, 2, 1, "pool_one", "pool_two", 1, 1),
    "export": ("tgt_conn", "tgt", "ord*", 3, 1),
    "custom": (3, 1),
}
COMMON_WRITTEN_COLUMNS = (
    "schedule_interval",
    "operator_notes",
    "application_notes",
    "auto_regenerate_dag",
    "airflow_notes",
    "sudo_user",
    "timezone",
    "email",
    "email_on_failure",
    "email_on_retries",
    "tags",
    "CAST(sla_warning_time AS CHAR)",
    "concurrency",
)


@DAG_KINDS
def test_update_airflow_dag_replaces_every_field_of_an_existing_dag(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
) -> None:
    _add_airflow_dag(db_connection, kind, operator_notes="old", tags="old")

    response = client.post(
        f"/airflow/dags/{kind}/dag_a",
        json=DAG_WRITE_COMMON | DAG_WRITE_FULL[kind],
        headers=auth_headers,
    )

    assert response.status_code == 200
    assert _dag_row(db_connection, kind, *COMMON_WRITTEN_COLUMNS) == (
        "05:00",
        "op",
        "app",
        0,
        "air",
        "etl",
        "UTC",
        "ops@example.com",
        1,
        1,
        "t1",
        "02:00:00",
        6,
    )
    assert (
        _dag_row(db_connection, kind, *DAG_WRITTEN_COLUMNS[kind]) == (DAG_WRITTEN[kind])
    )


@DAG_KINDS
def test_update_airflow_dag_stores_its_tasks(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
) -> None:
    _add_airflow_task(db_connection, "dag_a", "kept")
    task = {
        "name": "prepare",
        "type": "shell script",
        "placement": "before main",
        "include_in_airflow": True,
        "task_config": "/usr/bin/true",
    }

    response = client.post(
        f"/airflow/dags/{kind}/dag_a",
        json={"name": "dag_a", "tasks": [task]},
        headers=auth_headers,
    )

    assert response.status_code == 200
    assert _task_names(db_connection) == [("dag_a", "kept"), ("dag_a", "prepare")]


@pytest.mark.parametrize(
    ("kind", "other"),
    [
        ("import", "export"),
        ("import", "custom"),
        ("export", "import"),
        ("export", "custom"),
        ("custom", "import"),
        ("custom", "export"),
    ],
)
def test_update_airflow_dag_with_a_name_of_another_type_returns_409(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
    other: str,
) -> None:
    if other == "custom":
        insert_row(
            db_connection,
            "airflow_custom_dags",
            dag_name="dag_a",
            schedule_interval="None",
        )
    else:
        _add_airflow_dag(db_connection, other)

    response = client.post(
        f"/airflow/dags/{kind}/dag_a", json={"name": "dag_a"}, headers=auth_headers
    )

    assert response.status_code == 409
    assert response.json() == {
        "detail": f"The Airflow DAG name is already used by a DAG of type {other}"
    }
    assert _dag_names(db_connection, kind) == []


@DAG_KINDS
def test_get_airflow_dag_of_unknown_dag_returns_404_and_ends_its_transaction(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
) -> None:
    response = client.get(f"/airflow/dags/{kind}/nope", headers=auth_headers)

    # An open transaction on the table would make the TRUNCATE wait.
    db_connection.execute(
        sa.text(
            f"SET STATEMENT lock_wait_timeout = 2 FOR TRUNCATE TABLE {DAG_TABLES[kind]}"
        )
    )
    assert response.status_code == 404


@DAG_KINDS
def test_bulk_delete_of_airflow_dags_removes_their_tasks(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
) -> None:
    for name in ("dag_a", "dag_b"):
        _add_airflow_dag(db_connection, kind, name)
        _add_airflow_task(db_connection, name, "prepare")

    client.request(
        "DELETE",
        f"/airflow/dags/{kind}",
        json=[{"name": "dag_a"}],
        headers=auth_headers,
    )

    assert _task_names(db_connection) == [("dag_b", "prepare")]


@DAG_KINDS
def test_update_airflow_dag_with_an_invalid_task_changes_nothing(
    rest_server: ModuleType,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
) -> None:
    _add_airflow_dag(db_connection, kind, operator_notes="old")
    task = {
        "name": "prepare",
        "type": "shell script",
        "placement": "after main",
        "connection": "unknown_conn",
        "include_in_airflow": True,
    }

    with TestClient(rest_server.app, raise_server_exceptions=False) as client:
        response = client.post(
            f"/airflow/dags/{kind}/dag_a",
            json={"name": "dag_a", "operator_notes": "new", "tasks": [task]},
            headers=auth_headers,
        )

    assert response.status_code == 422
    assert _dag_row(db_connection, kind, "operator_notes") == ("old",)
    assert _task_names(db_connection) == []


@pytest.mark.parametrize(
    ("kind", "other"),
    [
        ("import", "export"),
        ("import", "custom"),
        ("export", "import"),
        ("custom", "import"),
    ],
)
def test_bulk_delete_of_airflow_dags_keeps_the_tasks_of_another_dag_type(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
    other: str,
) -> None:
    if other == "custom":
        insert_row(
            db_connection,
            "airflow_custom_dags",
            dag_name="dag_a",
            schedule_interval="None",
        )
    else:
        _add_airflow_dag(db_connection, other)
    _add_airflow_task(db_connection, "dag_a", "prepare")

    client.request(
        "DELETE",
        f"/airflow/dags/{kind}",
        json=[{"name": "dag_a"}],
        headers=auth_headers,
    )

    assert _task_names(db_connection) == [("dag_a", "prepare")]


def test_get_all_airflow_dags_lists_custom_then_import_then_export_dags(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_airflow_dag(db_connection, "export", "exp_a", auto_regenerate_dag=0)
    _add_airflow_dag(db_connection, "import", "imp_b", schedule_interval="03:00")
    _add_airflow_dag(db_connection, "import", "imp_a")
    _add_airflow_dag(db_connection, "custom", "cus_a")

    response = client.get("/airflow/dags", headers=auth_headers)

    assert response.status_code == 200
    assert response.headers["content-rows"] == "4"
    assert response.json() == [
        {
            "name": "cus_a",
            "type": "custom",
            "schedule_interval": "None",
            "auto_regenerate_dag": True,
        },
        {
            "name": "imp_a",
            "type": "import",
            "schedule_interval": "None",
            "auto_regenerate_dag": True,
        },
        {
            "name": "imp_b",
            "type": "import",
            "schedule_interval": "03:00",
            "auto_regenerate_dag": True,
        },
        {
            "name": "exp_a",
            "type": "export",
            "schedule_interval": "None",
            "auto_regenerate_dag": False,
        },
    ]


@DAG_KINDS
@pytest.mark.parametrize(
    ("task", "status_code", "result", "remaining"),
    [
        ("prepare", 200, "ok", [("dag_a", "load"), ("dag_b", "prepare")]),
        (
            "nope",
            404,
            "Airflow Task on DAG does not exist",
            [("dag_a", "load"), ("dag_a", "prepare"), ("dag_b", "prepare")],
        ),
    ],
    ids=["known", "unknown"],
)
def test_delete_task_from_airflow_dag_removes_it_or_returns_404(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
    task: str,
    status_code: int,
    result: str,
    remaining: list[tuple[str, str]],
) -> None:
    _add_airflow_dag(db_connection, kind, "dag_a")
    _add_airflow_task(db_connection, "dag_a", "prepare")
    _add_airflow_task(db_connection, "dag_a", "load")
    _add_airflow_task(db_connection, "dag_b", "prepare")

    response = client.delete(f"/airflow/dags/{kind}/dag_a/{task}", headers=auth_headers)

    assert response.status_code == status_code
    assert response.json() == {"result": result}
    assert _task_names(db_connection) == remaining


@pytest.mark.parametrize(
    ("kind", "other"),
    [("import", "custom"), ("export", "import"), ("custom", "export")],
)
def test_delete_task_of_a_dag_of_another_type_returns_404_and_keeps_it(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
    other: str,
) -> None:
    _add_airflow_dag(db_connection, other, "dag_a")
    _add_airflow_task(db_connection, "dag_a", "prepare")

    response = client.delete(
        f"/airflow/dags/{kind}/dag_a/prepare", headers=auth_headers
    )

    assert response.status_code == 404
    assert response.json() == {"result": "Airflow DAG does not exist"}
    assert _task_names(db_connection) == [("dag_a", "prepare")]


@DAG_KINDS
def test_delete_task_of_a_dag_without_a_dag_row_removes_it(
    client: TestClient,
    auth_headers: dict[str, str],
    db_connection: sa.Connection,
    kind: str,
) -> None:
    _add_airflow_task(db_connection, "dag_a", "prepare")

    response = client.delete(
        f"/airflow/dags/{kind}/dag_a/prepare", headers=auth_headers
    )

    assert response.status_code == 200
    assert _task_names(db_connection) == []


def test_get_all_airflow_dags_with_a_name_in_two_dag_tables_returns_500(
    client: TestClient, auth_headers: dict[str, str], db_connection: sa.Connection
) -> None:
    _add_airflow_dag(db_connection, "import", "dag_a")
    _add_airflow_dag(db_connection, "custom", "dag_a")

    response = client.get("/airflow/dags", headers=auth_headers)

    # An open transaction on the table would make the TRUNCATE wait.
    db_connection.execute(
        sa.text(
            "SET STATEMENT lock_wait_timeout = 2 FOR TRUNCATE TABLE airflow_custom_dags"
        )
    )
    assert response.status_code == 500
    assert response.json() == {
        "detail": "Airflow DAG 'dag_a' exists in more than one DAG table"
    }
