import clickhouse_connect.dbapi
import jinja2
import pandas as pd
from sqlalchemy import create_engine, text

from tushare_integration.settings import TushareIntegrationSettings


FAR_FUTURE_TS = "9999-12-31 00:00:00"


class DBEngine(object):
    current_date_sql = "CURRENT_DATE()"
    current_version_sql = f"'{FAR_FUTURE_TS}.000'"

    def __init__(self, settings: TushareIntegrationSettings):
        self.settings = settings
        self.templates = {
            'create': jinja2.Template(
                open(
                    f'tushare_integration/schema/template/{self.settings.database.db_type.lower()}/table.jinja2'
                ).read()
            ),
            'insert': jinja2.Template(
                open(
                    f'tushare_integration/schema/template/{self.settings.database.db_type.lower()}/insert.jinja2'
                ).read()
            ),
            'upsert': jinja2.Template(
                open(
                    f'tushare_integration/schema/template/{self.settings.database.db_type.lower()}/upsert.jinja2'
                ).read()
            ),
        }

        self.functions = {
            'to_date': 'to_date',
        }

    def insert(self, table_name: str, schema: dict, data: pd.DataFrame) -> None:
        raise NotImplementedError

    def upsert(self, table_name: str, schema: dict, data: pd.DataFrame) -> None:
        raise NotImplementedError

    def create_table(self, table_name: str, schema: dict) -> None:
        raise NotImplementedError

    def query_df(self, sql: str) -> pd.DataFrame:
        raise NotImplementedError

    def query(self, sql: str) -> pd.DataFrame:
        raise NotImplementedError


class SQLAlchemyEngine(DBEngine):
    def __init__(self, settings: TushareIntegrationSettings):
        super().__init__(settings)
        self.conn = create_engine(self.settings.database.get_uri()).connect()

    def insert(self, table_name: str, schema: dict, data: pd.DataFrame) -> None:
        column_bindings = self.build_column_bindings(data.columns.tolist())
        sql = self.templates['insert'].render(
            db_name=self.settings.database.db_name,
            table_name=table_name,
            columns=data.columns.tolist(),
            column_bindings=column_bindings,
            template_params=self.settings.database.template_params,
        )

        self.conn.execute(statement=text(sql), parameters=self.build_bound_records(data, column_bindings))  # type: ignore

    def upsert(self, table_name: str, schema: dict, data: pd.DataFrame) -> None:
        column_bindings = self.build_column_bindings(data.columns.tolist())
        sql = self.templates['upsert'].render(
            db_name=self.settings.database.db_name,
            table_name=table_name,
            columns=data.columns.tolist(),
            column_bindings=column_bindings,
            primary_key=schema.get('primary_key', []),
            template_params=self.settings.database.template_params,
        )
        self.conn.execute(statement=text(sql), parameters=self.build_bound_records(data, column_bindings))  # type: ignore

    @staticmethod
    def build_column_bindings(columns: list[str]) -> list[dict[str, str]]:
        return [{"name": column, "bind": f"col_{index}"} for index, column in enumerate(columns)]

    @staticmethod
    def build_bound_records(data: pd.DataFrame, column_bindings: list[dict[str, str]]) -> list[dict[str, object]]:
        return [
            {binding["bind"]: row[binding["name"]] for binding in column_bindings}
            for row in data.to_dict("records")
        ]

    def create_table(self, table_name: str, schema: dict) -> None:
        self.conn.execute(
            statement=text(
                self.templates['create'].render(
                    db_name=self.settings.database.db_name,
                    table_name=table_name,
                    **schema,
                    template_params=self.settings.database.template_params,
                )
            )
        )

    def query_df(self, sql: str) -> pd.DataFrame:
        return pd.read_sql(sql, self.conn)

    def query(self, sql: str):
        return self.conn.execute(statement=text(sql))


class MySQLEngine(SQLAlchemyEngine):
    def __init__(self, settings: TushareIntegrationSettings):
        super().__init__(settings)
        self.functions['to_date'] = 'Date'


class ApacheDorisEngine(SQLAlchemyEngine):
    def __init__(self, settings: TushareIntegrationSettings):
        super().__init__(settings)
        self.functions['to_date'] = 'to_date'


class ClickhouseEngine(DBEngine):
    current_date_sql = "today()"
    current_version_sql = f"toDateTime64('{FAR_FUTURE_TS}', 3)"

    def __init__(
        self,
        settings: TushareIntegrationSettings,
        send_receive_timeout: int | None = None,
        query_settings: dict[str, object] | None = None,
        *,
        autogenerate_session_id: bool | None = None,
        connect_timeout: int | None = None,
        query_retries: int | None = None,
    ):
        super().__init__(settings)

        client_kwargs = {
            "host": settings.database.host,
            "port": settings.database.port,
            "username": settings.database.user,
            "password": settings.database.password,
            "database": settings.database.db_name,
            "apply_server_timezone": True,
        }
        if send_receive_timeout is not None:
            client_kwargs["send_receive_timeout"] = send_receive_timeout
        if query_settings:
            client_kwargs["settings"] = query_settings
        if autogenerate_session_id is not None:
            client_kwargs["autogenerate_session_id"] = autogenerate_session_id
        if connect_timeout is not None:
            client_kwargs["connect_timeout"] = connect_timeout
        if query_retries is not None:
            client_kwargs["query_retries"] = query_retries

        self.client = clickhouse_connect.get_client(**client_kwargs)

        self.functions['to_date'] = 'toDate'

    def insert(self, table_name: str, schema: dict, data: pd.DataFrame) -> None:
        self.client.insert_df(table_name, data)

    def upsert(self, table_name: str, schema: dict, data: pd.DataFrame) -> None:
        self.client.insert_df(table_name, data)

    def create_table(self, table_name: str, schema: dict) -> None:
        self.client.query(
            self.templates['create'].render(
                db_name=self.settings.database.db_name,
                table_name=table_name,
                **schema,
                template_params=self.settings.database.template_params,
            )
        )
        self.sync_missing_columns(table_name, schema)

    @staticmethod
    def quote_identifier(identifier: str) -> str:
        return f"`{identifier.replace('`', '``')}`"

    @staticmethod
    def quote_string(value: str) -> str:
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"

    @classmethod
    def column_type_sql(cls, column: dict) -> str:
        data_type = column["data_type"]
        match data_type:
            case "str" | "json":
                type_sql = "String"
            case "int":
                type_sql = "Int64"
            case "float" | "number":
                type_sql = "Float64"
            case "date":
                type_sql = "Date32"
            case "datetime":
                type_sql = "DateTime64"
            case _:
                raise ValueError(f"Unsupported ClickHouse data type: {data_type}")

        if column.get("nullable"):
            return f"Nullable({type_sql})"
        return type_sql

    @classmethod
    def default_value_sql(cls, column: dict) -> str:
        data_type = column["data_type"]
        match data_type:
            case "str" | "json":
                return cls.quote_string("")
            case "int" | "float" | "number":
                return "0"
            case "date":
                return cls.quote_string("1970-01-01")
            case "datetime":
                return cls.quote_string("1970-01-01 00:00:00")
            case _:
                raise ValueError(f"Unsupported ClickHouse data type: {data_type}")

    @classmethod
    def add_column_sql(cls, db_name: str, table_name: str, column: dict) -> str:
        column_sql = (
            f"ALTER TABLE {cls.quote_identifier(db_name)}.{cls.quote_identifier(table_name)} "
            f"ADD COLUMN IF NOT EXISTS {cls.quote_identifier(column['name'])} {cls.column_type_sql(column)}"
        )
        if not column.get("nullable"):
            column_sql += f" DEFAULT {cls.default_value_sql(column)}"
        if column.get("comment"):
            column_sql += f" COMMENT {cls.quote_string(column['comment'])}"
        return column_sql

    def sync_missing_columns(self, table_name: str, schema: dict) -> None:
        db_name = self.settings.database.db_name
        existing_columns = self.client.query_df(
            "SELECT name FROM system.columns "
            f"WHERE database = {self.quote_string(db_name)} "
            f"AND table = {self.quote_string(table_name)}"
        )
        existing_column_names = set(existing_columns["name"].tolist()) if "name" in existing_columns else set()

        for column in schema.get("columns", []):
            if column["name"] not in existing_column_names:
                self.client.query(self.add_column_sql(db_name, table_name, column))

    def query_df(self, sql: str) -> pd.DataFrame:
        return self.client.query_df(sql)

    def query(self, sql: str, *, settings: dict[str, object] | None = None):
        if settings is not None:
            return self.client.query(sql, settings=settings)
        return self.client.query(sql)


class DatabaseEngineFactory(object):
    @staticmethod
    def create(
        settings: TushareIntegrationSettings,
        clickhouse_send_receive_timeout: int | None = None,
        clickhouse_query_settings: dict[str, object] | None = None,
    ) -> DBEngine:
        if settings.database.db_type == 'clickhouse':
            return ClickhouseEngine(
                settings,
                send_receive_timeout=clickhouse_send_receive_timeout,
                query_settings=clickhouse_query_settings,
            )
        elif settings.database.db_type == 'doris':
            return ApacheDorisEngine(settings)
        elif settings.database.db_type == 'mysql':
            return MySQLEngine(settings)
        else:
            raise NotImplementedError
