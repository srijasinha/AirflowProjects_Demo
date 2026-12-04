import pandas as pd
from DB_Connection import get_connection

def main():
    conn = get_connection()
    cursor = conn.cursor()

    try:
        # Find staging tables
        cursor.execute("SHOW TABLES LIKE 'stg_%'")
        tables = [row[0] for row in cursor.fetchall()]

        for table in tables:

            print("\nProcessing:", table)

            # Read staging data
            cursor.execute(f"SELECT * FROM `{table}`")
            rows = cursor.fetchall()
            columns = []
            for col in cursor.description:
                columns.append(col[0])
            df = pd.DataFrame(rows, columns=columns)

            print("Rows before cleaning:", len(df))

            if df.empty:
                print("Skipping: staging table is empty")
                continue

        # Clean data
            df = df.drop_duplicates()
            # Remove leading and trailing spaces
            df = df.map(lambda x: x.strip() if isinstance(x, str) else x)

            # 3. Replace empty strings and blank spaces
            df = df.replace(r"^\s*$", pd.NA, regex=True)

    # 4. Replace NULL strings (case-insensitive)
            df = df.replace(r"(?i)^null$", pd.NA, regex=True)

            # Replace remaining missing values
            df = df.fillna("Default")
            df.columns = df.columns.str.lower()
            
            # Convert to Python objects
            df = df.astype(object)
            print("Rows after cleaning:", len(df))

            if df.empty:
                print("Skipping: all rows were removed during cleaning")
                continue

            # Load data in trans table
            target = table.replace("stg_", "trans_", 1)

            cursor.execute("SHOW TABLES LIKE %s", (target,))
            result = cursor.fetchone()

            if result is None:
                print("Target table does not exist:", target)
                continue

            # Convert ID column to integer
            id_column = next(
                (col for col in df.columns if col.endswith("_id")),
                None
            )

            if id_column:
                df[id_column] = pd.to_numeric(
                    df[id_column], errors="coerce"
                ).fillna(0).astype(int)

            print("NULL values:")
            print(df.isnull().sum())

            # Convert all pandas missing values to Python None
            df = df.astype(object)        
            # Insert data

            cols = ", ".join(f"`{col}`" for col in df.columns)
            values = ", ".join(["%s"] * len(df.columns))

            try:
                for row in df.values.tolist():

                    cursor.execute(
                        f"SELECT COUNT(*) FROM `{target}` "
                        f"WHERE `{id_column}` = %s",
                        (id_column,)
                    )

                            

                    exists = cursor.fetchone()[0]

                    if exists == 0:
                        insert_sql = f"""
                            INSERT INTO `{target}` ({cols})
                            VALUES ({values})
                        """

                        cursor.execute(insert_sql, row)

                conn.commit()

                print("Successfully processed:", target)

            except Exception as e:
                conn.rollback()
                print("Error:", e)
        
    finally:
        cursor.close()
        conn.close()

    print("\nTransformation completed!")

if __name__ == "__main__":
    main()