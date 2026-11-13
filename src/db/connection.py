import os

from sqlalchemy import create_engine
from sqlalchemy.engine import URL

DATABASE_URL = URL.create(
    drivername="postgresql+psycopg2",
    username="crypto_user",
    password="crypto_password",
    host="localhost",
    port=5432,
    database="crypto_market",
)

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
)