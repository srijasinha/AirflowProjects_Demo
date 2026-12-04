from DB_Connection import get_connection

def main():
    def load_raw_data(df, table_name, id_column):

        conn = get_connection()
        cursor = conn.cursor()

        sql = f"""
            INSERT INTO {table_name} ({', '.join(df.columns)})
            SELECT {', '.join(['%s'] * len(df.columns))}
            WHERE NOT EXISTS (
                SELECT 1 FROM {table_name} WHERE {id_column} = %s
            )
        """

        for row in df.collect():
            values = tuple(row)
            row_data = row.asDict()

            cursor.execute(
                sql,
                values + (row_data[id_column],)
            )

        conn.commit()
        cursor.close()
        conn.close()

        print(f"{table_name} loaded successfully!")


if __name__ == "__main__":
    main()