// Creates the Cassandra YCSB keyspace and table with ELECT's table setup, so all three
// systems in the ELECT comparison use the same table options: leveled compaction
// (4 MB SSTables, fanout 10, as in ELECT's README), compression off (as in ELECT's scripts),
// caching off and read_repair NONE. Only the keyspace's replication factor (3) and the
// table name (usertable; ELECT needs usertable0) differ from create_table_elect_compr_off.
// Exits with 1 if any statement fails.
#include <cassandra.h>
#include <iostream>
#include <string>
#include <unistd.h>

static const char* CONTACT = "10.10.1.2";

static const char* OPTIONS =
    " WITH caching = { 'keys' : 'NONE', 'rows_per_partition' : 'none' }"
    " AND read_repair='NONE'"
    " AND compression = { 'enabled' : false }"
    " AND compaction = {'class': 'LeveledCompactionStrategy', 'sstable_size_in_mb': '4', 'fanout_size': '10'};";

// Runs one statement. Returns true on success; prints the error otherwise.
static bool run(CassSession* session, const std::string& query, const char* what) {
    CassStatement* statement = cass_statement_new(query.c_str(), 0);
    CassFuture* future = cass_session_execute(session, statement);
    cass_future_wait(future);
    bool ok = cass_future_error_code(future) == CASS_OK;
    if (!ok) {
        const char* msg;
        size_t len;
        cass_future_error_message(future, &msg, &len);
        std::cerr << "Failed: " << what << ": " << std::string(msg, len) << std::endl;
    } else {
        std::cerr << "OK: " << what << std::endl;
    }
    cass_statement_free(statement);
    cass_future_free(future);
    return ok;
}

int main() {
    CassCluster* cluster = cass_cluster_new();
    CassSession* session = cass_session_new();
    cass_cluster_set_contact_points(cluster, CONTACT);
    cass_cluster_set_whitelist_filtering(cluster, CONTACT);

    CassFuture* connect_future = cass_session_connect(session, cluster);
    cass_future_wait(connect_future);
    bool ok = cass_future_error_code(connect_future) == CASS_OK;
    if (!ok) {
        const char* msg;
        size_t len;
        cass_future_error_message(connect_future, &msg, &len);
        std::cerr << "Connection error: " << std::string(msg, len) << std::endl;
    } else {
        std::cout << "Connected to Cassandra cluster!" << std::endl;
        ok = run(session,
                 "CREATE KEYSPACE IF NOT EXISTS ycsb WITH replication = {"
                 "'class': 'SimpleStrategy', 'replication_factor': '3' } AND DURABLE_WRITES = true;",
                 "create keyspace ycsb (RF=3)");
        sleep(5);
        ok = ok && run(session,
                       std::string("CREATE TABLE IF NOT EXISTS ycsb.usertable ("
                                   "y_id varchar, field0 varchar, PRIMARY KEY (y_id))") + OPTIONS,
                       "create table ycsb.usertable");
        sleep(10);
    }

    cass_future_free(connect_future);
    cass_session_free(session);
    cass_cluster_free(cluster);
    std::cout << (ok ? "Cassandra table ready (RF=3, leveled 4 MB, compression off)" : "ERROR: Cassandra table not fully created") << std::endl;
    return ok ? 0 : 1;
}
