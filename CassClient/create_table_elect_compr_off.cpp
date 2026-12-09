// Creates ELECT's YCSB keyspace and tables.
// Table setup as in ELECT's own scripts (scripts/run/start-client.sh): keyspace ycsb with RF=3,
// table usertable0, leveled compaction (4 MB SSTables, fanout 10, as in ELECT's README) and
// compression off. Plus caching off and read_repair NONE, as on the LEAST and Cassandra tables.
// create_table_ec_lcs4_compr_off and create_table_rep_lcs4_compr_off use the same options.
// ELECT creates usertable1 and usertable2 itself, with default options, when usertable0
// is created, so they are altered to the same options afterwards.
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

// ELECT may need a moment to create usertable1/2, so retry the ALTER for up to 60 s.
static bool alter_with_retry(CassSession* session, const std::string& table) {
    std::string query = "ALTER TABLE ycsb." + table + OPTIONS;
    for (int attempt = 1; attempt <= 12; attempt++) {
        if (run(session, query, ("alter ycsb." + table).c_str()))
            return true;
        std::cerr << "  retrying in 5 s (" << attempt << "/12)" << std::endl;
        sleep(5);
    }
    return false;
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
        std::cout << "Connected to ELECT cluster!" << std::endl;
        ok = run(session,
                 "CREATE KEYSPACE IF NOT EXISTS ycsb WITH replication = {"
                 "'class': 'SimpleStrategy', 'replication_factor': '3' } AND DURABLE_WRITES = true;",
                 "create keyspace ycsb (RF=3)");
        sleep(5);
        ok = ok && run(session,
                       std::string("CREATE TABLE IF NOT EXISTS ycsb.usertable0 ("
                                   "y_id varchar, field0 varchar, PRIMARY KEY (y_id))") + OPTIONS,
                       "create table ycsb.usertable0");
        // give ELECT time to create usertable1/2 before the first ALTER
        sleep(30);
        ok = ok && alter_with_retry(session, "usertable1");
        ok = ok && alter_with_retry(session, "usertable2");
        sleep(5);
    }

    cass_future_free(connect_future);
    cass_session_free(session);
    cass_cluster_free(cluster);
    std::cout << (ok ? "ELECT tables ready (compression off)" : "ERROR: ELECT tables not fully created") << std::endl;
    return ok ? 0 : 1;
}
