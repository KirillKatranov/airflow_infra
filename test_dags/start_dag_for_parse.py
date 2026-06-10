from datetime import datetime

from airflow.sdk import DAG

def select_from_db(sql: str) -> pd.DataFrame:
    """
    Выполняет SQL запрос и возвращает DataFrame.
    
    Args:
        sql: SQL запрос для выполнения
        
    Returns:
        DataFrame с результатами запроса и нормализованными названиями колонок
    """
    hook = PostgresHook(postgres_conn_id='postgres_analytics_new_conn')
    engine = hook.get_sqlalchemy_engine()
    with engine.connect() as connection:
        result = connection.execute(text(sql))
        df = pd.DataFrame(result.fetchall(), columns=result.keys())
        df = clean_column_names(df)
    return df
    
def get_api_keys(**kwargs) -> None:
    """Получает список активных API ключей и сохраняет в XCom."""
    query_keys = """
        SELECT legal_entity, api_key
        FROM api_keys_wb
        WHERE (expiration_time AT TIME ZONE 'UTC') >= NOW()
    """

    df_keys = select_from_db(query_keys)
    logger.info(f'Получено {len(df_keys)} активных ключей')
    kwargs['ti'].xcom_push(key='api_keys', value=df_keys.to_dict('records')) 
with DAG(dag_id="parse_orders_wb", start_date=datetime(2026, 5, 13, 2), schedule="* 3 * * *", catchup=False):
    