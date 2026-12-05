"""مولّد تلقائياً — مكتبة prefect_sqlalchemy لـ APL.

مكتبة prefect_sqlalchemy للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية prefect_sqlalchemy، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

PREFECT_SQLALCHEMY_FUNCS = {
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector",
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور_أغلق": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector.close",
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور_بلوك_ينيتياليزاتيون": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector.block_initialization",
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور_جلب_كلينت": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector.get_client",
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور_جلب_كونيكتيون": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector.get_connection",
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور_جلب_ينجين": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector.get_engine",
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور_ريسيت_كونيكتيونس": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector.reset_connections",
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور_فيتش_كثير": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector.fetch_many",
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور_فيتش_كل": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector.fetch_all",
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور_فيتش_واحد": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector.fetch_one",
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور_موديل_بوست_ينيت": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector.model_post_init",
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور_يكسيكوت": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector.execute",
    "بريفيكت_سقلالتشيمي_داتاباس_اسينك_سقل_التشيمي_كونيكتور_يكسيكوت_كثير": "prefect_sqlalchemy.database.AsyncSqlAlchemyConnector.execute_many",
    "بريفيكت_سقلالتشيمي_داتاباس_تشيك_ماك_ورل": "prefect_sqlalchemy.database.check_make_url",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور": "prefect_sqlalchemy.database.SqlAlchemyConnector",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور_أغلق": "prefect_sqlalchemy.database.SqlAlchemyConnector.close",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور_بلوك_ينيتياليزاتيون": "prefect_sqlalchemy.database.SqlAlchemyConnector.block_initialization",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور_جلب_كلينت": "prefect_sqlalchemy.database.SqlAlchemyConnector.get_client",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور_جلب_كونيكتيون": "prefect_sqlalchemy.database.SqlAlchemyConnector.get_connection",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور_جلب_ينجين": "prefect_sqlalchemy.database.SqlAlchemyConnector.get_engine",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور_ريسيت_كونيكتيونس": "prefect_sqlalchemy.database.SqlAlchemyConnector.reset_connections",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور_فيتش_كثير": "prefect_sqlalchemy.database.SqlAlchemyConnector.fetch_many",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور_فيتش_كل": "prefect_sqlalchemy.database.SqlAlchemyConnector.fetch_all",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور_فيتش_واحد": "prefect_sqlalchemy.database.SqlAlchemyConnector.fetch_one",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور_موديل_بوست_ينيت": "prefect_sqlalchemy.database.SqlAlchemyConnector.model_post_init",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور_يكسيكوت": "prefect_sqlalchemy.database.SqlAlchemyConnector.execute",
    "بريفيكت_سقلالتشيمي_داتاباس_سقل_التشيمي_كونيكتور_يكسيكوت_كثير": "prefect_sqlalchemy.database.SqlAlchemyConnector.execute_many",
    "بريفيكت_سقلالتشيمي_كريدينتيالس_اسينك_دريفير": "prefect_sqlalchemy.credentials.AsyncDriver",
    "بريفيكت_سقلالتشيمي_كريدينتيالس_تزامن_دريفير": "prefect_sqlalchemy.credentials.SyncDriver",
    "بريفيكت_سقلالتشيمي_كريدينتيالس_كونيكتيون_كومبونينتس": "prefect_sqlalchemy.credentials.ConnectionComponents",
    "بريفيكت_سقلالتشيمي_كريدينتيالس_كونيكتيون_كومبونينتس_إنشاء_ورل": "prefect_sqlalchemy.credentials.ConnectionComponents.create_url",
}

PREFECT_SQLALCHEMY_CONSTS = {
    "بريفيكت_سقلالتشيمي_داتاباس_سقلالتشيمي_فيرسيون": "prefect_sqlalchemy.database.SQLALCHEMY_VERSION",
}

IMPORT_MODULES = ['prefect_sqlalchemy', 'prefect_sqlalchemy.credentials', 'prefect_sqlalchemy.database']
IMPORT_CHECK = r"(?<![\w.])(?:prefect_sqlalchemy)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

PREFECT_SQLALCHEMY_HELP = [
    "# prefect_sqlalchemy - مكتبة prefect_sqlalchemy للغة APL",
]

_PREFECT_SQLALCHEMY_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _prefect_sqlalchemy_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in PREFECT_SQLALCHEMY_CONSTS:
        return PREFECT_SQLALCHEMY_CONSTS[word]
    if word in PREFECT_SQLALCHEMY_FUNCS:
        return PREFECT_SQLALCHEMY_FUNCS[word] + (open_paren or "")
    return match.group(0)


def PREFECT_SQLALCHEMY_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _PREFECT_SQLALCHEMY_TOKEN.sub(_prefect_sqlalchemy_replace, text)
