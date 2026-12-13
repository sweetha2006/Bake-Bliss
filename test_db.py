from database.db_connection import get_db_connection

connection = get_db_connection()

if connection:
    print("MySQL Connected Successfully!")

    cursor = connection.cursor()
    cursor.execute("SHOW TABLES")

    for table in cursor.fetchall():
        print(table)

    cursor.close()
    connection.close()
else:
    print("Connection Failed!")