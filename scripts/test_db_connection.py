from sqlalchemy import text

from src.db.connection import engine


try:
    with engine.connect() as connection:
        result = connection.execute(text("SELECT 1"))

        print("[SUCCESS] PostgreSQL connection established.")
        print(f"[TEST] SELECT 1 = {result.scalar()}")

except Exception as e:
    print(f"[ERROR] Database connection failed: {e}")

finally:
    engine.dispose()