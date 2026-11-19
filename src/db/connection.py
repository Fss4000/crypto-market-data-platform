
import os

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import URL


load_dotenv()

DATABASE_URL = URL.create(
    drivername="postgresql+psycopg2",
    username=os.getenv("CRYPTO_DB_USER"),
    password=os.getenv("CRYPTO_DB_PASSWORD"),
    host=os.getenv("CRYPTO_DB_HOST", "localhost"),
    port=5432,
    database=os.getenv("CRYPTO_DB_NAME"),
)

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
)
