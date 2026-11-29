

from pathlib import Path
import sys

from aq.warehouse import connection


def main():
    project_root = Path(__file__).resolve().parents[1]
    migration_file = project_root / "sql" / "migration_grid_model.sql"

    if not migration_file.is_file():
        raise FileNotFoundError(
            f"Migration file not found: {migration_file}"
        )

    sql = migration_file.read_text(encoding="utf-8-sig")

    if not sql.strip():
        raise ValueError("Migration file is empty.")

    if any(line.strip().upper() == "GO" for line in sql.splitlines()):
        raise ValueError(
            "GO separators found. This runner expects one SQL batch."
        )

    print("Migration file:", migration_file)
    print("SQL characters:", len(sql))
    print("Connecting to AirQuality...")

    c = None

    try:
        c = connection()
        c.autocommit(True)

        cur = c.cursor()

        print("Connected successfully.")
        print("Executing migration...")

        cur.execute(sql)

        while cur.nextset():
            pass

        print("Migration execution finished.")

        cur.execute("SELECT COUNT(*) FROM dbo.FactReading")
        print("FactReading rows:", cur.fetchone()[0])

        cur.execute("SELECT COUNT(*) FROM dbo.DimGridPoint")
        print("DimGridPoint rows:", cur.fetchone()[0])

        cur.execute("""
            SELECT
                GridPointId,
                GridVersion,
                Latitude,
                Longitude
            FROM dbo.DimGridPoint
            ORDER BY GridPointId
        """)

        print("\nRegistered grid points:")
        for row in cur.fetchall():
            print(row)

        cur.close()

    except Exception as exc:
        print("\nMIGRATION FAILED:")
        print(type(exc).__name__ + ":", exc)
        sys.exit(1)

    finally:
        if c is not None:
            c.close()


if __name__ == "__main__":
    main()
