import asyncio
from functools import partial
from app.db.cassandra import get_cassandra_session
from app.core.logging import get_logger

logger = get_logger(__name__)


async def async_execute(query: str, params=None):
    loop = asyncio.get_running_loop()
    session = get_cassandra_session()
    func = partial(session.execute, query, params)
    return await loop.run_in_executor(None, func)


async def async_execute_many(queries_with_params: list):
    loop = asyncio.get_running_loop()
    session = get_cassandra_session()

    def _exec_all():
        results = []
        for query, params in queries_with_params:
            results.append(session.execute(query, params))
        return results

    return await loop.run_in_executor(None, _exec_all)
