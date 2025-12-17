#include "common.h"
#include <stdlib.h>
#include <ctype.h>

// --- Constants ---
#define MAX_CLIENTS 100
#define MAX_SS 20
#define HASH_MAP_SIZE 1024

// --- Data Structures ---

// Forward declaration
typedef struct file_node file_node_t;

// LRU Cache Entry for file lookups
typedef struct cache_entry {
    char filename[128];
    file_node_t *file_ptr;
    time_t last_access;
    struct cache_entry *prev;
    struct cache_entry *next;
} cache_entry_t;

// LRU Cache Structure
typedef struct {
    cache_entry_t *head;  // Most recently used
    cache_entry_t *tail;  // Least recently used
    int size;
    int capacity;
    pthread_mutex_t cache_mutex;
} lru_cache_t;

// Stores info about a connected client
typedef struct {
    int sock_fd;
    char username[128];
    char ip[16];
} client_info_t;

// Stores info about a connected storage server
typedef struct {
    int nm_sock_fd;       // Socket for NM-to-SS communication
    char ip[16];
    int client_port;      // Port for Clients to connect to
    pthread_mutex_t sock_mutex; // To serialize send/recv on this socket
    int is_alive;         // For fault tolerance: 1 if alive, 0 if dead
    time_t last_heartbeat; // Last time we received heartbeat
} storage_server_t;

// Access Control List (linked list)
typedef struct file_access {
    char username[128];
    char permissions; // 'R' or 'W'
    struct file_access *next;
} file_access_t;

// Access Request (linked list)
typedef struct access_request {
    char username[128];
    char filename[128];
    char requested_perm; // 'R' or 'W'
    time_t request_time;
    struct access_request *next;
} access_request_t;

// Checkpoint info (linked list)
typedef struct checkpoint {
    char tag[64];
    time_t created_at;
    struct checkpoint *next;
} checkpoint_t;

// File metadata (node in a hash map)
struct file_node {
    char filename[128];
    char filepath[256];    // Full path with folder (e.g., "/docs/file.txt")
    char owner[128];
    storage_server_t *ss_location; // Primary storage server
    storage_server_t *replica_ss[2]; // Backup replicas (max 2)
    int num_replicas;
    file_access_t *access_list;
    checkpoint_t *checkpoints;  // List of checkpoints
    int is_folder;          // 1 if this is a folder, 0 if file
    struct file_node *next; // For hash collision
};


// --- Global State (Protected by Mutexes) ---

// Active Clients
client_info_t active_clients[MAX_CLIENTS];
int num_clients = 0;
pthread_mutex_t client_list_mutex = PTHREAD_MUTEX_INITIALIZER;

// Active Storage Servers
storage_server_t active_ss[MAX_SS];
int num_ss = 0;
pthread_mutex_t ss_list_mutex = PTHREAD_MUTEX_INITIALIZER;

// Master File Map (Hash Table)
file_node_t *file_map[HASH_MAP_SIZE];
pthread_mutex_t file_map_mutex = PTHREAD_MUTEX_INITIALIZER;

// LRU Cache for file lookups
lru_cache_t file_cache;

// Cache Statistics
int cache_hits = 0;
int cache_misses = 0;

// Access Requests Queue
access_request_t *access_requests_head = NULL;
pthread_mutex_t access_requests_mutex = PTHREAD_MUTEX_INITIALIZER;

// User Registry (for tracking all users who have ever connected)
typedef struct user_registry_node {
    char username[128];
    time_t first_seen;
    time_t last_seen;
    int total_connections;
    struct user_registry_node *next;
} user_registry_node_t;

user_registry_node_t *user_registry = NULL;
pthread_mutex_t user_registry_mutex = PTHREAD_MUTEX_INITIALIZER;

// Logging
FILE *nm_log_file = NULL;


// --- Function Prototypes ---
void *handle_connection(void *sock_ptr);
void client_command_loop(client_info_t *client);
void cleanup_client(client_info_t *client);
unsigned long hash(const char *str);
file_node_t *file_map_find(const char *filename);
int file_map_add(const char *filename, const char *owner, storage_server_t *ss);
int file_map_remove(const char *filename);
int check_permission(const char *username, file_node_t *file, char perm);
storage_server_t *pick_storage_server();

// Bonus Feature Handlers
void handle_createfolder(client_info_t *client, const char *foldername);
void handle_move(client_info_t *client, const char *filename, const char *folder);
void handle_viewfolder(client_info_t *client, const char *folder);
void handle_checkpoint(client_info_t *client, const char *filename, const char *tag);
void handle_viewcheckpoint(client_info_t *client, const char *filename, const char *tag);
void handle_revert(client_info_t *client, const char *filename, const char *tag);
void handle_listcheckpoints(client_info_t *client, const char *filename);
void handle_requestaccess(client_info_t *client, const char *filename, char perm);
void handle_viewrequests(client_info_t *client);
void handle_approverequest(client_info_t *client, const char *username, const char *filename, char perm);
void handle_denyrequest(client_info_t *client, const char *username, const char *filename);
void *heartbeat_monitor(void *arg);
void replicate_file_to_backups(file_node_t *file, const char *operation);

// LRU Cache Functions
void cache_init(lru_cache_t *cache, int capacity);
file_node_t *cache_get(lru_cache_t *cache, const char *filename);
void cache_put(lru_cache_t *cache, const char *filename, file_node_t *file_ptr);
void cache_remove_entry(lru_cache_t *cache, cache_entry_t *entry);
void cache_move_to_head(lru_cache_t *cache, cache_entry_t *entry);
cache_entry_t *cache_find_entry(lru_cache_t *cache, const char *filename);
void cache_invalidate(lru_cache_t *cache, const char *filename);

// User Registry Functions
int user_registry_add_or_update(const char *username);
int user_registry_exists(const char *username);
void user_registry_display_all();

// Command Handlers
void handle_list(client_info_t *client);
void handle_view(client_info_t *client, const char *flags);
void handle_info(client_info_t *client, const char *filename);
void handle_access(client_info_t *client, const char *cmd);
void handle_redirect(client_info_t *client, const char *cmd, char perm);
void handle_create(client_info_t *client, const char *filename);
void handle_delete(client_info_t *client, const char *filename);
void handle_exec(client_info_t *client, const char *filename);
void send_simple_reply(int sock, const char *msg, const char *log_msg);

// --- Main Server ---

int main() {
    int listen_fd;
    struct sockaddr_in server_addr, client_addr;
    socklen_t client_len = sizeof(client_addr);

    // Initialize log file
    nm_log_file = fopen("nm.log", "a");
    if (!nm_log_file) {
        fprintf(stderr, "Warning: Could not open nm.log for logging\n");
    }
    log_message(nm_log_file, "NM", "INFO", NULL, NULL, 0, "Name Server starting...");

    // Initialize file map
    for (int i = 0; i < HASH_MAP_SIZE; i++) {
        file_map[i] = NULL;
    }
    
    // Initialize LRU cache (capacity 100 as per requirements)
    cache_init(&file_cache, 100);

    // Get and display our IP address
    char local_ip[32];
    get_local_ip(local_ip, sizeof(local_ip));
    printf("NM: Name Server starting on %s:%d\n", local_ip, NM_PORT);
    
    char msg[256];
    snprintf(msg, sizeof(msg), "Name Server IP: %s, Port: %d", local_ip, NM_PORT);
    log_message(nm_log_file, "NM", "INFO", NULL, local_ip, NM_PORT, msg);

    listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) die("socket() failed");

    int opt = 1;
    if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        die("setsockopt() failed");
    }

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY; // Bind to all interfaces (0.0.0.0)
    server_addr.sin_port = htons(NM_PORT);

    if (bind(listen_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        die("bind() failed");
    }

    if (listen(listen_fd, 10) < 0) {
        die("listen() failed");
    }

    printf("NM: Name Server listening on ALL interfaces (0.0.0.0:%d)\n", NM_PORT);
    printf("NM: Clients/SS can connect using: %s:%d\n", local_ip, NM_PORT);
    
    // Start heartbeat monitor thread for fault tolerance
    pthread_t heartbeat_tid;
    if (pthread_create(&heartbeat_tid, NULL, heartbeat_monitor, NULL) != 0) {
        fprintf(stderr, "Warning: Could not start heartbeat monitor\n");
    } else {
        pthread_detach(heartbeat_tid);
        printf("NM: Heartbeat monitor started\n");
        log_message(nm_log_file, "NM", "INFO", NULL, NULL, 0, "Heartbeat monitor started");
    }
    
    // Log initial cache stats
    char cache_msg[256];
    snprintf(cache_msg, sizeof(cache_msg), "Cache initialized: Capacity=%d, Hits=%d, Misses=%d", 
             file_cache.capacity, cache_hits, cache_misses);
    log_message(nm_log_file, "NM", "INFO", NULL, NULL, 0, cache_msg);

    while (1) {
        int *client_sock_ptr = malloc(sizeof(int));
        if (!client_sock_ptr) {
            perror("malloc failed");
            continue;
        }

        *client_sock_ptr = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (*client_sock_ptr < 0) {
            perror("accept() failed");
            free(client_sock_ptr);
            continue;
        }

        pthread_t tid;
        if (pthread_create(&tid, NULL, handle_connection, client_sock_ptr) != 0) {
            perror("pthread_create() failed");
            close(*client_sock_ptr);
            free(client_sock_ptr);
        }
        pthread_detach(tid);
    }

    return 0;
}

/**
 * @brief (Phase 1) Thread main: Handles a new connection.
 * Determines if it's a Client or SS and calls the appropriate handler.
 */
void *handle_connection(void *sock_ptr) {
    int sock = *(int *)sock_ptr;
    free(sock_ptr);
    char buffer[BUFFER_SIZE];
    
    // Read the first initialization message
    memset(buffer, 0, BUFFER_SIZE);
    if (recv(sock, buffer, BUFFER_SIZE - 1, 0) <= 0) {
        fprintf(stderr, "NM: Failed to receive init message.\n");
        close(sock);
        return NULL;
    }
    strip_newline(buffer);

    // --- Handle Client Registration ---
    if (strncmp(buffer, MSG_INIT_CLIENT, strlen(MSG_INIT_CLIENT)) == 0) {
        char username[128];
        if (sscanf(buffer, "%*s %127s", username) != 1) {
            send_simple_reply(sock, MSG_ERROR "Invalid INIT_CLIENT format\n", "NM: Invalid INIT_CLIENT");
            close(sock);
            return NULL;
        }

        pthread_mutex_lock(&client_list_mutex);
        if (num_clients >= MAX_CLIENTS) {
            pthread_mutex_unlock(&client_list_mutex);
            send_simple_reply(sock, MSG_ERROR "Server full\n", "NM: Client limit reached");
            close(sock);
            return NULL;
        }

        // Add client to global list
        client_info_t *new_client = &active_clients[num_clients++];
        new_client->sock_fd = sock;
        strcpy(new_client->username, username);
        strcpy(new_client->ip, "127.0.0.1"); // Get from socket if needed
        pthread_mutex_unlock(&client_list_mutex);

        // Add/update user in registry
        int is_new_user = user_registry_add_or_update(username);
        
        char msg[256];
        if (is_new_user) {
            snprintf(msg, sizeof(msg), "New user '%s' registered (first connection)", username);
            log_message(nm_log_file, "NM", "INFO", username, new_client->ip, 0, msg);
            printf("NM: New user '%s' registered!\n", username);
        } else {
            snprintf(msg, sizeof(msg), "User '%s' logged in (returning user)", username);
            log_message(nm_log_file, "NM", "INFO", username, new_client->ip, 0, msg);
            printf("NM: Welcome back, '%s'!\n", username);
        }
        
        send_simple_reply(sock, MSG_ACK, NULL);
        
        // Enter the command loop for this client
        client_command_loop(new_client);
        
        // After loop, clean up
        cleanup_client(new_client);
    }
    // --- Handle Storage Server Registration ---
    else if (strncmp(buffer, MSG_INIT_SS, strlen(MSG_INIT_SS)) == 0) {
        char ss_ip[16];
        int ss_port;
        char *file_list_str;
        
        if (sscanf(buffer, "%*s %15s %d", ss_ip, &ss_port) != 2) {
            send_simple_reply(sock, MSG_ERROR "Invalid INIT_SS format\n", "NM: Invalid INIT_SS");
            close(sock);
            return NULL;
        }
        
        pthread_mutex_lock(&ss_list_mutex);
        if (num_ss >= MAX_SS) {
            pthread_mutex_unlock(&ss_list_mutex);
            send_simple_reply(sock, MSG_ERROR "Server full (SS)\n", "NM: SS limit reached");
            close(sock);
            return NULL;
        }

        // Add SS to global list
        storage_server_t *new_ss = &active_ss[num_ss++];
        new_ss->nm_sock_fd = sock;
        strcpy(new_ss->ip, ss_ip);
        new_ss->client_port = ss_port;
        new_ss->is_alive = 1;
        new_ss->last_heartbeat = time(NULL);
        pthread_mutex_init(&new_ss->sock_mutex, NULL);
        pthread_mutex_unlock(&ss_list_mutex);

        char msg[256];
        snprintf(msg, sizeof(msg), "Storage Server registered with %d files", 0);
        log_message(nm_log_file, "NM", "INFO", NULL, ss_ip, ss_port, msg);

        // Parse file list and add to map
        file_list_str = strchr(buffer, ' '); // Find first space (after INIT_SS)
        if (file_list_str) file_list_str = strchr(file_list_str + 1, ' '); // Find second (after IP)
        if (file_list_str) file_list_str = strchr(file_list_str + 1, ' '); // Find third (after port)
        
        int file_count = 0;
        if (file_list_str) {
            char *filename = strtok(file_list_str + 1, " \n\t"); // Also split on newline and tab
            while(filename) {
                // For initial files, assign "system" as owner
                file_map_add(filename, "system", new_ss);
                file_count++;
                
                char file_msg[256];
                snprintf(file_msg, sizeof(file_msg), "Registered file: %s (owner: system)", filename);
                log_message(nm_log_file, "NM", "INFO", NULL, ss_ip, ss_port, file_msg);
                
                filename = strtok(NULL, " \n\t"); // Also split on newline and tab
            }
        }
        
        send_simple_reply(sock, MSG_ACK, NULL);
        // This thread is done. The socket (new_ss->nm_sock_fd) is now
        // stored globally and will be used by *other* threads.
        // The SS's main thread will just block on recv() on this socket.
    }
    // --- Handle Unknown ---
    else {
        send_simple_reply(sock, MSG_ERROR "Unknown init message\n", "NM: Unknown init");
        close(sock);
    }
    
    return NULL;
}

/**
 * @brief (Phase 2/3) Main loop for a connected client.
 * Receives and parses commands.
 */
void client_command_loop(client_info_t *client) {
    char buffer[BUFFER_SIZE];
    char command[128], arg1[128], arg2[128], arg3[128];

    while (1) {
        memset(buffer, 0, BUFFER_SIZE);
        if (recv(client->sock_fd, buffer, BUFFER_SIZE - 1, 0) <= 0) {
            char msg[256];
            snprintf(msg, sizeof(msg), "Client '%s' disconnected", client->username);
            log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
            break;
        }
        strip_newline(buffer);
        if (strlen(buffer) == 0) continue;

        char msg[256];
        snprintf(msg, sizeof(msg), "Received command: %s", buffer);
        log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);

        // Reset args
        memset(command, 0, sizeof(command));
        memset(arg1, 0, sizeof(arg1));
        memset(arg2, 0, sizeof(arg2));
        memset(arg3, 0, sizeof(arg3));
        sscanf(buffer, "%127s %127s %127s %127s", command, arg1, arg2, arg3);
        
        for(int i = 0; command[i]; i++) command[i] = toupper(command[i]);

        // --- Phase 2 Commands ---
        if (strcmp(command, "LIST") == 0) {
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, "Processing LIST command");
            handle_list(client);
        } else if (strcmp(command, "VIEW") == 0) {
            char log_msg[256];
            snprintf(log_msg, sizeof(log_msg), "Processing VIEW command with flags: %s", arg1);
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, log_msg);
            handle_view(client, arg1); // arg1 is flags like "-a"
        } else if (strcmp(command, "INFO") == 0) {
            handle_info(client, arg1); // arg1 is filename (already logged inside)
        } else if (strcmp(command, "ADDACCESS") == 0 || strcmp(command, "REMACCESS") == 0) {
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, "Processing access control command");
            handle_access(client, buffer);
        }
        // --- Phase 3 Redirect Commands ---
        else if (strcmp(command, "READ") == 0) {
            char log_msg[256];
            snprintf(log_msg, sizeof(log_msg), "Processing READ command for: %s", arg1);
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, log_msg);
            handle_redirect(client, buffer, 'R');
        } else if (strcmp(command, "WRITE") == 0) {
            char log_msg[256];
            snprintf(log_msg, sizeof(log_msg), "Processing WRITE command for: %s", arg1);
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, log_msg);
            handle_redirect(client, buffer, 'W');
        } else if (strcmp(command, "STREAM") == 0) {
            char log_msg[256];
            snprintf(log_msg, sizeof(log_msg), "Processing STREAM command for: %s", arg1);
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, log_msg);
            handle_redirect(client, buffer, 'R');
        } else if (strcmp(command, "UNDO") == 0) {
            char log_msg[256];
            snprintf(log_msg, sizeof(log_msg), "Processing UNDO command for: %s", arg1);
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, log_msg);
            handle_redirect(client, buffer, 'W');
        }
        // --- Phase 3 Forward/Exec Commands ---
        else if (strcmp(command, "CREATE") == 0) {
            char log_msg[256];
            snprintf(log_msg, sizeof(log_msg), "Processing CREATE command for: %s", arg1);
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, log_msg);
            handle_create(client, arg1);
        } else if (strcmp(command, "DELETE") == 0) {
            char log_msg[256];
            snprintf(log_msg, sizeof(log_msg), "Processing DELETE command for: %s", arg1);
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, log_msg);
            handle_delete(client, arg1);
        } else if (strcmp(command, "EXEC") == 0) {
            char log_msg[256];
            snprintf(log_msg, sizeof(log_msg), "Processing EXEC command for: %s", arg1);
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, log_msg);
            handle_exec(client, arg1);
        }
        // --- Debug/Stats Commands ---
        else if (strcmp(command, "CACHESTATS") == 0) {
            char stats_buffer[BUFFER_SIZE];
            float hit_rate = (cache_hits + cache_misses) > 0 ? 
                            (float)cache_hits / (cache_hits + cache_misses) * 100 : 0;
            snprintf(stats_buffer, sizeof(stats_buffer),
                     "%sCache Statistics:\n"
                     "-> Size: %d/%d entries\n"
                     "-> Hits: %d\n"
                     "-> Misses: %d\n"
                     "-> Hit Rate: %.2f%%\n"
                     "%s",
                     MSG_DATA_START, file_cache.size, file_cache.capacity,
                     cache_hits, cache_misses, hit_rate, MSG_DATA_END);
            send(client->sock_fd, stats_buffer, strlen(stats_buffer), 0);
            
            char msg[256];
            snprintf(msg, sizeof(msg), "Cache stats requested (hits: %d, misses: %d, rate: %.2f%%)",
                     cache_hits, cache_misses, hit_rate);
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, msg);
        }
        else if (strcmp(command, "USERINFO") == 0) {
            char user_buffer[BUFFER_SIZE * 2];
            strcpy(user_buffer, MSG_DATA_START);
            strcat(user_buffer, "User Registry:\n");
            
            pthread_mutex_lock(&user_registry_mutex);
            user_registry_node_t *curr = user_registry;
            int count = 0;
            while (curr) {
                char temp[256];
                char first_seen[64], last_seen[64];
                struct tm *tm_info;
                
                tm_info = localtime(&curr->first_seen);
                strftime(first_seen, sizeof(first_seen), "%Y-%m-%d %H:%M:%S", tm_info);
                
                tm_info = localtime(&curr->last_seen);
                strftime(last_seen, sizeof(last_seen), "%Y-%m-%d %H:%M:%S", tm_info);
                
                snprintf(temp, sizeof(temp), 
                        "-> %s (First: %s, Last: %s, Logins: %d)\n",
                        curr->username, first_seen, last_seen, curr->total_connections);
                strcat(user_buffer, temp);
                count++;
                curr = curr->next;
            }
            pthread_mutex_unlock(&user_registry_mutex);
            
            char footer[128];
            snprintf(footer, sizeof(footer), "Total Users: %d\n", count);
            strcat(user_buffer, footer);
            strcat(user_buffer, MSG_DATA_END);
            
            send(client->sock_fd, user_buffer, strlen(user_buffer), 0);
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, 
                       "User info requested");
        }
        // --- Bonus: Folder Operations ---
        else if (strcmp(command, "CREATEFOLDER") == 0) {
            handle_createfolder(client, arg1);
        } else if (strcmp(command, "MOVE") == 0) {
            handle_move(client, arg1, arg2);
        } else if (strcmp(command, "VIEWFOLDER") == 0) {
            handle_viewfolder(client, arg1);
        }
        // --- Bonus: Checkpoint Operations ---
        else if (strcmp(command, "CHECKPOINT") == 0) {
            handle_checkpoint(client, arg1, arg2);
        } else if (strcmp(command, "VIEWCHECKPOINT") == 0) {
            handle_viewcheckpoint(client, arg1, arg2);
        } else if (strcmp(command, "REVERT") == 0) {
            handle_revert(client, arg1, arg2);
        } else if (strcmp(command, "LISTCHECKPOINTS") == 0) {
            handle_listcheckpoints(client, arg1);
        }
        // --- Bonus: Access Requests ---
        else if (strcmp(command, "REQUESTACCESS") == 0) {
            // Support both "R" and "-R" formats
            char perm = (arg2[0] == '-') ? arg2[1] : arg2[0];
            handle_requestaccess(client, arg1, perm);
        } else if (strcmp(command, "VIEWREQUESTS") == 0) {
            handle_viewrequests(client);
        } else if (strcmp(command, "APPROVE") == 0) {
            // APPROVE <request_id>
            int req_id = atoi(arg1);
            if (req_id > 0) {
                // Find request by ID and approve it
                pthread_mutex_lock(&access_requests_mutex);
                pthread_mutex_lock(&file_map_mutex);
                
                access_request_t *req = access_requests_head;
                access_request_t *prev = NULL;
                int current_id = 1;
                int found = 0;
                
                // First pass: count only requests for files owned by this client
                while (req) {
                    file_node_t *file = file_map_find(req->filename);
                    if (file && strcmp(file->owner, client->username) == 0) {
                        if (current_id == req_id) {
                            // Found the request - save details before removing
                            char username[128], filename[128];
                            char perm = req->requested_perm;
                            strcpy(username, req->username);
                            strcpy(filename, req->filename);
                            
                            // Remove from request list
                            if (prev) {
                                prev->next = req->next;
                            } else {
                                access_requests_head = req->next;
                            }
                            
                            // Find the file again to grant access
                            file_node_t *target_file = file_map_find(filename);
                            if (target_file) {
                                // Grant access
                                file_access_t *new_access = malloc(sizeof(file_access_t));
                                if (new_access) {
                                    strcpy(new_access->username, username);
                                    new_access->permissions = perm;
                                    new_access->next = target_file->access_list;
                                    target_file->access_list = new_access;
                                    found = 1;
                                    
                                    printf("NM: Granted %c access to %s for file %s\n", perm, username, filename);
                                    
                                    char log_msg[256];
                                    snprintf(log_msg, sizeof(log_msg), "Access granted: %s -> %c on %s", 
                                             username, perm, filename);
                                    log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, log_msg);
                                }
                            }
                            free(req);
                            break;
                        }
                        current_id++;
                    }
                    prev = req;
                    req = req->next;
                }
                
                pthread_mutex_unlock(&file_map_mutex);
                pthread_mutex_unlock(&access_requests_mutex);
                
                if (found) {
                    send_simple_reply(client->sock_fd, MSG_ACK, NULL);
                } else {
                    send_simple_reply(client->sock_fd, MSG_ERROR "Request not found\n", NULL);
                }
            } else {
                send_simple_reply(client->sock_fd, MSG_ERROR "Usage: APPROVE <request_id>\n", NULL);
            }
        } else if (strcmp(command, "DENY") == 0) {
            // DENY <request_id>
            int req_id = atoi(arg1);
            if (req_id > 0) {
                pthread_mutex_lock(&access_requests_mutex);
                pthread_mutex_lock(&file_map_mutex);
                
                access_request_t *req = access_requests_head;
                access_request_t *prev = NULL;
                int current_id = 1;
                int found = 0;
                
                while (req) {
                    file_node_t *file = file_map_find(req->filename);
                    if (file && strcmp(file->owner, client->username) == 0) {
                        if (current_id == req_id) {
                            // Remove request
                            if (prev) {
                                prev->next = req->next;
                            } else {
                                access_requests_head = req->next;
                            }
                            free(req);
                            found = 1;
                            break;
                        }
                        current_id++;
                    }
                    prev = req;
                    req = req->next;
                }
                
                pthread_mutex_unlock(&file_map_mutex);
                pthread_mutex_unlock(&access_requests_mutex);
                
                if (found) {
                    send_simple_reply(client->sock_fd, MSG_ACK, NULL);
                } else {
                    send_simple_reply(client->sock_fd, MSG_ERROR "Request not found\n", NULL);
                }
            } else {
                send_simple_reply(client->sock_fd, MSG_ERROR "Usage: DENY <request_id>\n", NULL);
            }
        } else if (strcmp(command, "APPROVEREQUEST") == 0) {
            char perm = arg3[1]; // Get permission from "-R" or "-W"
            handle_approverequest(client, arg1, arg2, perm);
        } else if (strcmp(command, "DENYREQUEST") == 0) {
            handle_denyrequest(client, arg1, arg2);
        }
        // --- Unknown ---
        else {
            char log_msg[256];
            snprintf(log_msg, sizeof(log_msg), "Unknown command received: %s", command);
            log_message(nm_log_file, "NM", "ERROR", client->username, client->ip, 0, log_msg);
            send_simple_reply(client->sock_fd, MSG_ERROR "Unknown command\n", NULL);
        }
    }
}

/**
 * @brief (Phase 2) Handles LIST command - shows all registered users (not just active).
 */
void handle_list(client_info_t *client) {
    char big_buffer[BUFFER_SIZE * 2];
    char temp_buffer[256];
    
    strcpy(big_buffer, MSG_DATA_START);
    
    // List all users from registry (includes disconnected users)
    pthread_mutex_lock(&user_registry_mutex);
    int user_count = 0;
    user_registry_node_t *curr = user_registry;
    while (curr) {
        // Check if user is currently active
        int is_active = 0;
        pthread_mutex_lock(&client_list_mutex);
        for (int i = 0; i < num_clients; i++) {
            if (strcmp(active_clients[i].username, curr->username) == 0) {
                is_active = 1;
                break;
            }
        }
        pthread_mutex_unlock(&client_list_mutex);
        
        snprintf(temp_buffer, sizeof(temp_buffer), "-> %s%s\n", 
                 curr->username, is_active ? " (online)" : "");
        strcat(big_buffer, temp_buffer);
        user_count++;
        curr = curr->next;
    }
    pthread_mutex_unlock(&user_registry_mutex);
    
    strcat(big_buffer, MSG_DATA_END);
    send(client->sock_fd, big_buffer, strlen(big_buffer), 0);
    
    char msg[256];
    snprintf(msg, sizeof(msg), "LIST response sent: %d users listed", user_count);
    log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, msg);
}

/**
 * @brief (Phase 2) Handles VIEW command.
 */
void handle_view(client_info_t *client, const char *flags) {
    char big_buffer[BUFFER_SIZE * 2]; // Needs to be large
    char temp_buffer[256];
    int show_all = (flags && (strcmp(flags, "-a") == 0 || strcmp(flags, "-al") == 0));
    int file_count = 0;
    
    strcpy(big_buffer, MSG_DATA_START);
    
    pthread_mutex_lock(&file_map_mutex);
    for (int i = 0; i < HASH_MAP_SIZE; i++) {
        for (file_node_t *node = file_map[i]; node != NULL; node = node->next) {
            int has_permission = (strcmp(client->username, node->owner) == 0);
            
            // Check access list for permissions (including system files)
            if (!has_permission) {
                for (file_access_t *acc = node->access_list; acc != NULL; acc = acc->next) {
                    if (strcmp(acc->username, client->username) == 0) {
                        has_permission = 1;
                        break;
                    }
                }
            }
            
            if (show_all || has_permission) {
                file_count++;
                // VIEW -l or -al (details) - simplified
                if (flags && strchr(flags, 'l')) {
                    snprintf(temp_buffer, sizeof(temp_buffer), "| %-15s | %-10s |\n", node->filepath, node->owner);
                } else { // Simple view
                    // Show filepath if it's different from filename (i.e., file is in a folder)
                    if (strcmp(node->filename, node->filepath) != 0) {
                        snprintf(temp_buffer, sizeof(temp_buffer), "-> %s\n", node->filepath);
                    } else {
                        snprintf(temp_buffer, sizeof(temp_buffer), "-> %s\n", node->filename);
                    }
                }
                strcat(big_buffer, temp_buffer);
            }
        }
    }
    pthread_mutex_unlock(&file_map_mutex);
    
    strcat(big_buffer, MSG_DATA_END);
    send(client->sock_fd, big_buffer, strlen(big_buffer), 0);
    
    char msg[256];
    snprintf(msg, sizeof(msg), "VIEW response sent: %d files listed (flags: %s)", 
             file_count, flags ? flags : "none");
    log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, msg);
}

/**
 * @brief (Phase 2) Handles INFO command.
 */
void handle_info(client_info_t *client, const char *filename) {
    char msg[256];
    snprintf(msg, sizeof(msg), "INFO request for file: %s", filename);
    log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
    
    pthread_mutex_lock(&file_map_mutex);
    file_node_t *file = file_map_find(filename);
    if (!file) {
        pthread_mutex_unlock(&file_map_mutex);
        log_message(nm_log_file, "NM", "ERROR", client->username, NULL, 0, "File not found");
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }

    // Check permission - owner or explicit access grant
    int has_permission = (strcmp(client->username, file->owner) == 0);
    
    if (!has_permission) {
        for (file_access_t *acc = file->access_list; acc != NULL; acc = acc->next) {
            if (strcmp(acc->username, client->username) == 0) {
                has_permission = 1;
                break;
            }
        }
    }
    
    if (!has_permission) {
        pthread_mutex_unlock(&file_map_mutex);
        log_message(nm_log_file, "NM", "ERROR", client->username, NULL, 0, "Access denied for INFO");
        send_simple_reply(client->sock_fd, MSG_ERROR "Access denied\n", NULL);
        return;
    }
    
    // Get SS and fetch file metadata
    storage_server_t *ss = file->ss_location;
    
    // Build access list string
    char access_str[BUFFER_SIZE];
    snprintf(access_str, sizeof(access_str), "%s (RW)", file->owner);
    for (file_access_t *access = file->access_list; access != NULL; access = access->next) {
        char temp[128];
        snprintf(temp, sizeof(temp), ", %s (%s)", access->username, 
                 access->permissions == 'W' ? "RW" : "R");
        strcat(access_str, temp);
    }
    
    pthread_mutex_unlock(&file_map_mutex);
    
    // Fetch file stats from SS
    char ss_cmd[256];
    snprintf(ss_cmd, sizeof(ss_cmd), "INFO %s\n", filename);
    
    pthread_mutex_lock(&ss->sock_mutex);
    if (send(ss->nm_sock_fd, ss_cmd, strlen(ss_cmd), 0) < 0) {
        pthread_mutex_unlock(&ss->sock_mutex);
        log_message(nm_log_file, "NM", "ERROR", client->username, NULL, 0, "Failed to contact SS");
        send_simple_reply(client->sock_fd, MSG_ERROR "Failed to contact storage server\n", NULL);
        return;
    }
    
    // Receive file stats from SS
    char ss_reply[BUFFER_SIZE];
    memset(ss_reply, 0, sizeof(ss_reply));
    int n = recv(ss->nm_sock_fd, ss_reply, sizeof(ss_reply) - 1, 0);
    pthread_mutex_unlock(&ss->sock_mutex);
    
    if (n <= 0) {
        log_message(nm_log_file, "NM", "ERROR", client->username, NULL, 0, "SS did not respond to INFO");
        send_simple_reply(client->sock_fd, MSG_ERROR "Storage server error\n", NULL);
        return;
    }
    
    ss_reply[n] = '\0';
    
    // Parse SS response: size|created|modified|accessed|accessed_by
    long size_bytes = 0;
    char created[64] = "Unknown", modified[64] = "Unknown";
    char accessed[64] = "Unknown", accessed_by[128] = "Unknown";
    
    sscanf(ss_reply, "%ld|%63[^|]|%63[^|]|%63[^|]|%127s", 
           &size_bytes, created, modified, accessed, accessed_by);
    
    // Build INFO response
    char big_buffer[BUFFER_SIZE * 2];
    snprintf(big_buffer, sizeof(big_buffer),
             "%s--> File: %s\n"
             "--> Owner: %s\n"
             "--> Created: %s\n"
             "--> Last Modified: %s\n"
             "--> Size: %ld bytes\n"
             "--> Access: %s\n"
             "--> Last Accessed: %s by %s\n"
             "%s",
             MSG_DATA_START,
             file->filename,
             file->owner,
             created,
             modified,
             size_bytes,
             access_str,
             accessed,
             accessed_by,
             MSG_DATA_END);
    
    send(client->sock_fd, big_buffer, strlen(big_buffer), 0);
    
    snprintf(msg, sizeof(msg), "INFO sent for file: %s (size: %ld bytes)", filename, size_bytes);
    log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
}

/**
 * @brief (Phase 2) Handles ADDACCESS and REMACCESS commands.
 */
void handle_access(client_info_t *client, const char *cmd) {
    char command[128], flag_or_file[128], file_or_user[128], user[128];
    char perm = 0;
    
    sscanf(cmd, "%127s %127s %127s %127s", command, flag_or_file, file_or_user, user);
    
    const char *filename;
    const char *target_user;

    if (strcasecmp(command, "ADDACCESS") == 0) {
        if (strcmp(flag_or_file, "-R") == 0) perm = 'R';
        else if (strcmp(flag_or_file, "-W") == 0) perm = 'W';
        else {
            log_message(nm_log_file, "NM", "ERROR", client->username, client->ip, 0, 
                       "Access control: Invalid flag");
            send_simple_reply(client->sock_fd, MSG_ERROR "Invalid flag. Use -R or -W\n", NULL);
            return;
        }
        filename = file_or_user;
        target_user = user;
    } else { // REMACCESS
        filename = flag_or_file;
        target_user = file_or_user;
    }

    file_node_t *file = file_map_find(filename);
    if (!file) {
        log_message(nm_log_file, "NM", "ERROR", client->username, client->ip, 0, 
                   "Access control: File not found");
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }
    
    // Only owner can change permissions
    if (strcmp(client->username, file->owner) != 0) {
        log_message(nm_log_file, "NM", "ERROR", client->username, client->ip, 0, 
                   "Access control: Not owner");
        send_simple_reply(client->sock_fd, MSG_ERROR "Access denied (not owner)\n", NULL);
        return;
    }
    
    pthread_mutex_lock(&file_map_mutex);
    file_access_t *curr = file->access_list;
    file_access_t *prev = NULL;

    // Find existing entry
    while(curr && strcmp(curr->username, target_user) != 0) {
        prev = curr;
        curr = curr->next;
    }
    
    if (strcasecmp(command, "ADDACCESS") == 0) {
        if (curr) { // User already in list, just update perm
            curr->permissions = perm;
        } else { // Add new user to list
            file_access_t *new_access = malloc(sizeof(file_access_t));
            strcpy(new_access->username, target_user);
            new_access->permissions = perm;
            new_access->next = file->access_list;
            file->access_list = new_access;
        }
        
        char msg[256];
        snprintf(msg, sizeof(msg), "Access granted: %s -> %s (%c) on file %s", 
                 client->username, target_user, perm, filename);
        log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, msg);
    } else { // REMACCESS
        if (curr) { // Found user, remove them
            if (prev) prev->next = curr->next;
            else file->access_list = curr->next;
            free(curr);
            
            char msg[256];
            snprintf(msg, sizeof(msg), "Access removed: %s removed %s from file %s", 
                     client->username, target_user, filename);
            log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, msg);
        }
    }
    pthread_mutex_unlock(&file_map_mutex);
    send_simple_reply(client->sock_fd, MSG_ACK, NULL);
}


/**
 * @brief (Phase 3) Handles commands that redirect to SS (READ, WRITE, etc.).
 */
void handle_redirect(client_info_t *client, const char *cmd, char perm) {
    char command[128], filename[128];
    sscanf(cmd, "%127s %127s", command, filename);

    pthread_mutex_lock(&file_map_mutex);
    file_node_t *file = file_map_find(filename);
    if (!file) {
        pthread_mutex_unlock(&file_map_mutex);
        char msg[256];
        snprintf(msg, sizeof(msg), "Redirect failed: File '%s' not found", filename);
        log_message(nm_log_file, "NM", "ERROR", client->username, client->ip, 0, msg);
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }

    // Check permission: user must be owner OR have explicit access grant
    int has_permission = (strcmp(client->username, file->owner) == 0);
    
    printf("NM DEBUG: User='%s', File='%s', Owner='%s', IsOwner=%d, Perm='%c'\n", 
           client->username, filename, file->owner, has_permission, perm);
    
    if (!has_permission) {
        for (file_access_t *acc = file->access_list; acc != NULL; acc = acc->next) {
            if (strcmp(acc->username, client->username) == 0) {
                printf("NM DEBUG: Found access entry for %s with perm '%c'\n", acc->username, acc->permissions);
                if (acc->permissions == 'W' || (acc->permissions == 'R' && perm == 'R')) {
                    has_permission = 1;
                    break;
                }
            }
        }
    }
    
    printf("NM DEBUG: Final has_permission=%d\n", has_permission);
    
    if (!has_permission) {
        pthread_mutex_unlock(&file_map_mutex);
        char msg[256];
        snprintf(msg, sizeof(msg), "Redirect denied: User '%s' lacks %c permission for '%s'", 
                 client->username, perm, filename);
        log_message(nm_log_file, "NM", "ERROR", client->username, client->ip, 0, msg);
        send_simple_reply(client->sock_fd, MSG_ERROR "Access denied\n", NULL);
        return;
    }
    
    // Permission OK, send SS info to client
    storage_server_t *ss = file->ss_location;
    pthread_mutex_unlock(&file_map_mutex);
    
    char reply[256];
    snprintf(reply, sizeof(reply), "%s %s %d\n", MSG_OK_GOTO, ss->ip, ss->client_port);
    
    printf("NM: Redirecting '%s' for %s to %s:%d\n", client->username, command, ss->ip, ss->client_port);
    
    char msg[256];
    snprintf(msg, sizeof(msg), "Redirect successful: Command '%s' for file '%s' redirected to SS %s:%d", 
             command, filename, ss->ip, ss->client_port);
    log_message(nm_log_file, "NM", "INFO", client->username, client->ip, 0, msg);
    
    send(client->sock_fd, reply, strlen(reply), 0);
}

/**
 * @brief (Phase 3) Handles CREATE command.
 */
void handle_create(client_info_t *client, const char *filename) {
    pthread_mutex_lock(&file_map_mutex);
    if (file_map_find(filename)) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "File already exists\n", NULL);
        return;
    }
    pthread_mutex_unlock(&file_map_mutex);

    storage_server_t *ss = pick_storage_server();
    if (!ss) {
        send_simple_reply(client->sock_fd, MSG_ERROR "No storage servers available\n", NULL);
        return;
    }
    
    char ss_cmd[256];
    char ss_reply[BUFFER_SIZE];
    snprintf(ss_cmd, sizeof(ss_cmd), "%s %s\n", MSG_INTERNAL_CREATE, filename);
    
    printf("NM: Forwarding CREATE %s to %s:%d\n", filename, ss->ip, ss->client_port);

    // Lock socket for this single transaction
    pthread_mutex_lock(&ss->sock_mutex);
    if (send(ss->nm_sock_fd, ss_cmd, strlen(ss_cmd), 0) < 0) {
        pthread_mutex_unlock(&ss->sock_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "SS communication failed\n", "NM: SS send failed");
        return;
    }
    
    if (recv(ss->nm_sock_fd, ss_reply, BUFFER_SIZE - 1, 0) <= 0) {
        pthread_mutex_unlock(&ss->sock_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "SS communication failed (no ACK)\n", "NM: SS recv failed");
        return;
    }
    pthread_mutex_unlock(&ss->sock_mutex);

    // If SS confirms creation, add to our map
    if (strncmp(ss_reply, MSG_ACK, strlen(MSG_ACK)) == 0) {
        file_map_add(filename, client->username, ss);
        
        // BONUS: Assign replicas for fault tolerance (if we have multiple SS)
        pthread_mutex_lock(&file_map_mutex);
        file_node_t *file = file_map_find(filename);
        if (file && num_ss > 1) {
            int replica_count = 0;
            pthread_mutex_lock(&ss_list_mutex);
            for (int i = 0; i < num_ss && replica_count < 2; i++) {
                storage_server_t *backup_ss = &active_ss[i];
                if (backup_ss != ss && backup_ss->is_alive) {
                    file->replica_ss[replica_count++] = backup_ss;
                }
            }
            file->num_replicas = replica_count;
            pthread_mutex_unlock(&ss_list_mutex);
            
            if (replica_count > 0) {
                char rep_msg[256];
                snprintf(rep_msg, sizeof(rep_msg), "File %s replicated to %d backup servers", 
                        filename, replica_count);
                log_message(nm_log_file, "NM", "INFO", NULL, NULL, 0, rep_msg);
            }
        }
        pthread_mutex_unlock(&file_map_mutex);
        
        char msg[256];
        snprintf(msg, sizeof(msg), "File created: %s (owner: %s)", filename, client->username);
        log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
        
        send_simple_reply(client->sock_fd, MSG_ACK, NULL); // Send clean ACK
    } else {
        log_message(nm_log_file, "NM", "ERROR", client->username, NULL, 0, "File creation failed on SS");
        send(client->sock_fd, ss_reply, strlen(ss_reply), 0); // Forward ERROR
    }
}

/**
 * @brief (Phase 3) Handles DELETE command.
 */
void handle_delete(client_info_t *client, const char *filename) {
    pthread_mutex_lock(&file_map_mutex);
    file_node_t *file = file_map_find(filename);
    if (!file) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }
    
    // Only owner can delete
    if (strcmp(client->username, file->owner) != 0) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Access denied (not owner)\n", NULL);
        return;
    }

    storage_server_t *ss = file->ss_location;
    pthread_mutex_unlock(&file_map_mutex);
    
    char ss_cmd[256];
    char ss_reply[BUFFER_SIZE];
    snprintf(ss_cmd, sizeof(ss_cmd), "%s %s\n", MSG_INTERNAL_DELETE, filename);
    
    printf("NM: Forwarding DELETE %s to %s:%d\n", filename, ss->ip, ss->client_port);

    pthread_mutex_lock(&ss->sock_mutex);
    if (send(ss->nm_sock_fd, ss_cmd, strlen(ss_cmd), 0) < 0 || recv(ss->nm_sock_fd, ss_reply, BUFFER_SIZE - 1, 0) <= 0) {
        pthread_mutex_unlock(&ss->sock_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "SS communication failed\n", "NM: SS send/recv failed");
        return;
    }
    pthread_mutex_unlock(&ss->sock_mutex);

    if (strncmp(ss_reply, MSG_ACK, strlen(MSG_ACK)) == 0) {
        file_map_remove(filename); // Remove from map
        send(client->sock_fd, ss_reply, strlen(ss_reply), 0);
    } else {
        send(client->sock_fd, ss_reply, strlen(ss_reply), 0);
    }
}

/**
 * @brief (Phase 3) Handles EXEC command.
 */
void handle_exec(client_info_t *client, const char *filename) {
    pthread_mutex_lock(&file_map_mutex);
    file_node_t *file = file_map_find(filename);
    if (!file) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }
    
    // Check permission
    int has_permission = (strcmp(client->username, file->owner) == 0);
    
    // System files are accessible to everyone
    if (strcmp(file->owner, "system") == 0) {
        has_permission = 1;
    }
    
    if (!has_permission) {
        for (file_access_t *acc = file->access_list; acc != NULL; acc = acc->next) {
            if (strcmp(acc->username, client->username) == 0) {
                has_permission = 1;
                break;
            }
        }
    }
    
    if (!has_permission) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Access denied\n", NULL);
        return;
    }

    storage_server_t *ss = file->ss_location;
    pthread_mutex_unlock(&file_map_mutex);
    
    char ss_cmd[256];
    char ss_reply[BUFFER_SIZE];
    snprintf(ss_cmd, sizeof(ss_cmd), "%s %s\n", MSG_INTERNAL_FETCH, filename);
    
    printf("NM: Fetching %s from %s for EXEC\n", filename, ss->ip);

    // 1. Fetch file content from SS
    pthread_mutex_lock(&ss->sock_mutex);
    if (send(ss->nm_sock_fd, ss_cmd, strlen(ss_cmd), 0) < 0 || recv(ss->nm_sock_fd, ss_reply, BUFFER_SIZE - 1, 0) <= 0) {
        pthread_mutex_unlock(&ss->sock_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "SS communication failed (fetch)\n", "NM: SS fetch failed");
        return;
    }
    pthread_mutex_unlock(&ss->sock_mutex);

    // 2. Parse file content from SS reply
    if (strncmp(ss_reply, MSG_DATA_START, strlen(MSG_DATA_START)) != 0) {
        send_simple_reply(client->sock_fd, MSG_ERROR "SS returned invalid data\n", "NM: SS bad fetch reply");
        return;
    }
    char *content_start = ss_reply + strlen(MSG_DATA_START);
    char *content_end = strstr(content_start, MSG_DATA_END);
    if (!content_end) {
        send_simple_reply(client->sock_fd, MSG_ERROR "SS returned malformed data\n", "NM: SS malformed fetch");
        return;
    }
    *content_end = '\0'; // Terminate the content string

    // 3. Execute content using popen
    printf("NM: Executing content for '%s':\n%s\n", client->username, content_start);
    FILE *pipe = popen(content_start, "r");
    if (!pipe) {
        send_simple_reply(client->sock_fd, MSG_ERROR "Failed to execute command on server\n", "NM: popen failed");
        return;
    }
    
    // 4. Stream output back to client
    char pipe_buffer[1024];
    send(client->sock_fd, MSG_DATA_START, strlen(MSG_DATA_START), 0);
    while (fgets(pipe_buffer, sizeof(pipe_buffer), pipe) != NULL) {
        send(client->sock_fd, pipe_buffer, strlen(pipe_buffer), 0);
    }
    send(client->sock_fd, MSG_DATA_END, strlen(MSG_DATA_END), 0);
    pclose(pipe);
}

// --- Utility Functions ---

/**
 * @brief Removes a client from the global list.
 */
void cleanup_client(client_info_t *client) {
    pthread_mutex_lock(&client_list_mutex);
    for (int i = 0; i < num_clients; i++) {
        if (active_clients[i].sock_fd == client->sock_fd) {
            // Shift all subsequent clients down
            active_clients[i] = active_clients[num_clients - 1];
            num_clients--;
            break;
        }
    }
    pthread_mutex_unlock(&client_list_mutex);
    close(client->sock_fd);
}

/**
 * @brief djb2 hash function.
 */
unsigned long hash(const char *str) {
    unsigned long hash = 5381;
    int c;
    while ((c = *str++))
        hash = ((hash << 5) + hash) + c; 
    return hash % HASH_MAP_SIZE;
}

/**
 * @brief Finds a file in the hash map with LRU caching (NOT thread-safe - caller must hold lock).
 */
file_node_t *file_map_find(const char *filename) {
    // Try cache first (cache has its own mutex)
    file_node_t *cached = cache_get(&file_cache, filename);
    if (cached) {
        // Cache hit - verify it's still valid
        unsigned long index = hash(filename);
        file_node_t *node = file_map[index];
        while (node) {
            if (strcmp(node->filename, filename) == 0) {
                return node; // Valid cache entry
            }
            node = node->next;
        }
        // Cache entry is stale, invalidate it
        cache_invalidate(&file_cache, filename);
    }
    
    // Cache miss - search hash map
    unsigned long index = hash(filename);
    file_node_t *node = file_map[index];
    while (node) {
        if (strcmp(node->filename, filename) == 0) {
            // Found - add to cache
            cache_put(&file_cache, filename, node);
            return node;
        }
        node = node->next;
    }
    return NULL;
}

/**
 * @brief Adds a file to the hash map (thread-safe).
 */
int file_map_add(const char *filename, const char *owner, storage_server_t *ss) {
    pthread_mutex_lock(&file_map_mutex);
    
    if (file_map_find(filename)) {
        pthread_mutex_unlock(&file_map_mutex);
        return 0; // Already exists
    }

    file_node_t *new_node = malloc(sizeof(file_node_t));
    if (!new_node) die("malloc failed for file_node");
    
    strcpy(new_node->filename, filename);
    strcpy(new_node->filepath, filename); // Default: filepath = filename
    strcpy(new_node->owner, owner);
    new_node->ss_location = ss;
    new_node->access_list = NULL;
    new_node->checkpoints = NULL;
    new_node->is_folder = 0;
    new_node->num_replicas = 0;
    for (int i = 0; i < 2; i++) {
        new_node->replica_ss[i] = NULL;
    }
    
    unsigned long index = hash(filename);
    
    new_node->next = file_map[index]; // Insert at head
    file_map[index] = new_node;
    pthread_mutex_unlock(&file_map_mutex);
    
    printf("NM: Added file to map: %s (Owner: %s)\n", filename, owner);
    return 1;
}

/**
 * @brief Removes a file from the hash map (thread-safe).
 */
int file_map_remove(const char *filename) {
    unsigned long index = hash(filename);
    
    pthread_mutex_lock(&file_map_mutex);
    file_node_t *curr = file_map[index];
    file_node_t *prev = NULL;

    while (curr) {
        if (strcmp(curr->filename, filename) == 0) {
            if (prev) prev->next = curr->next;
            else file_map[index] = curr->next;
            
            // Free access list
            file_access_t *acc = curr->access_list;
            while(acc) {
                file_access_t *temp = acc;
                acc = acc->next;
                free(temp);
            }
            free(curr);
            pthread_mutex_unlock(&file_map_mutex);
            
            // Invalidate cache entry
            cache_invalidate(&file_cache, filename);
            
            printf("NM: Removed file from map: %s\n", filename);
            char msg[256];
            snprintf(msg, sizeof(msg), "File removed from map and cache: %s", filename);
            log_message(nm_log_file, "NM", "INFO", NULL, NULL, 0, msg);
            return 1;
        }
        prev = curr;
        curr = curr->next;
    }
    pthread_mutex_unlock(&file_map_mutex);
    return 0; // Not found
}

/**
 * @brief Checks if a user has the required permission for a file.
 */
int check_permission(const char *username, file_node_t *file, char perm) {
    // Owner always has permission
    if (strcmp(username, file->owner) == 0) {
        return 1;
    }
    
    // Check access list
    pthread_mutex_lock(&file_map_mutex); // Protects access list
    for (file_access_t *acc = file->access_list; acc != NULL; acc = acc->next) {
        if (strcmp(acc->username, username) == 0) {
            if (acc->permissions == 'W') { // Write implies Read
                pthread_mutex_unlock(&file_map_mutex);
                return 1; 
            }
            if (acc->permissions == 'R' && perm == 'R') {
                pthread_mutex_unlock(&file_map_mutex);
                return 1;
            }
        }
    }
    pthread_mutex_unlock(&file_map_mutex);
    return 0; // No permission
}

/**
 * @brief Simple round-robin to pick an SS for a new file.
 */
storage_server_t *pick_storage_server() {
    static int next_ss = 0;
    pthread_mutex_lock(&ss_list_mutex);
    if (num_ss == 0) {
        pthread_mutex_unlock(&ss_list_mutex);
        return NULL;
    }
    storage_server_t *ss = &active_ss[next_ss % num_ss];
    next_ss++;
    pthread_mutex_unlock(&ss_list_mutex);
    return ss;
}

/**
 * @brief Helper to send a simple reply and log it.
 */
void send_simple_reply(int sock, const char *msg, const char *log_msg) {
    if (log_msg) {
        fprintf(stderr, "%s\n", log_msg);
    }
    send(sock, msg, strlen(msg), 0);
}

// --- User Registry Implementation ---

/**
 * @brief Check if a user exists in the registry
 */
int user_registry_exists(const char *username) {
    pthread_mutex_lock(&user_registry_mutex);
    
    user_registry_node_t *curr = user_registry;
    while (curr) {
        if (strcmp(curr->username, username) == 0) {
            pthread_mutex_unlock(&user_registry_mutex);
            return 1;
        }
        curr = curr->next;
    }
    
    pthread_mutex_unlock(&user_registry_mutex);
    return 0;
}

/**
 * @brief Add a user to registry or update if exists (returns 1 if new user, 0 if existing)
 */
int user_registry_add_or_update(const char *username) {
    pthread_mutex_lock(&user_registry_mutex);
    
    // Check if user already exists
    user_registry_node_t *curr = user_registry;
    while (curr) {
        if (strcmp(curr->username, username) == 0) {
            // Update existing user
            curr->last_seen = time(NULL);
            curr->total_connections++;
            pthread_mutex_unlock(&user_registry_mutex);
            return 0; // Existing user
        }
        curr = curr->next;
    }
    
    // Add new user
    user_registry_node_t *new_user = malloc(sizeof(user_registry_node_t));
    strcpy(new_user->username, username);
    new_user->first_seen = time(NULL);
    new_user->last_seen = new_user->first_seen;
    new_user->total_connections = 1;
    new_user->next = user_registry;
    user_registry = new_user;
    
    pthread_mutex_unlock(&user_registry_mutex);
    return 1; // New user
}

/**
 * @brief Display all registered users (for debugging)
 */
void user_registry_display_all() {
    pthread_mutex_lock(&user_registry_mutex);
    
    printf("\n=== User Registry ===\n");
    user_registry_node_t *curr = user_registry;
    int count = 0;
    while (curr) {
        char first_seen[64], last_seen[64];
        struct tm *tm_info;
        
        tm_info = localtime(&curr->first_seen);
        strftime(first_seen, sizeof(first_seen), "%Y-%m-%d %H:%M:%S", tm_info);
        
        tm_info = localtime(&curr->last_seen);
        strftime(last_seen, sizeof(last_seen), "%Y-%m-%d %H:%M:%S", tm_info);
        
        printf("%d. %s (First: %s, Last: %s, Connections: %d)\n",
               ++count, curr->username, first_seen, last_seen, curr->total_connections);
        curr = curr->next;
    }
    printf("Total Users: %d\n", count);
    printf("===================\n\n");
    
    pthread_mutex_unlock(&user_registry_mutex);
}

// --- LRU Cache Implementation ---

/**
 * @brief Initialize the LRU cache
 */
void cache_init(lru_cache_t *cache, int capacity) {
    cache->head = NULL;
    cache->tail = NULL;
    cache->size = 0;
    cache->capacity = capacity;
    pthread_mutex_init(&cache->cache_mutex, NULL);
    printf("NM: LRU Cache initialized with capacity %d\n", capacity);
}

/**
 * @brief Find a cache entry by filename (NOT thread-safe - caller must hold lock)
 */
cache_entry_t *cache_find_entry(lru_cache_t *cache, const char *filename) {
    cache_entry_t *curr = cache->head;
    while (curr) {
        if (strcmp(curr->filename, filename) == 0) {
            return curr;
        }
        curr = curr->next;
    }
    return NULL;
}

/**
 * @brief Move an entry to the head (most recently used)
 */
void cache_move_to_head(lru_cache_t *cache, cache_entry_t *entry) {
    if (entry == cache->head) {
        return; // Already at head
    }
    
    // Remove from current position
    if (entry->prev) {
        entry->prev->next = entry->next;
    }
    if (entry->next) {
        entry->next->prev = entry->prev;
    }
    if (entry == cache->tail) {
        cache->tail = entry->prev;
    }
    
    // Insert at head
    entry->next = cache->head;
    entry->prev = NULL;
    if (cache->head) {
        cache->head->prev = entry;
    }
    cache->head = entry;
    
    if (cache->tail == NULL) {
        cache->tail = entry;
    }
}

/**
 * @brief Remove an entry from the cache
 */
void cache_remove_entry(lru_cache_t *cache, cache_entry_t *entry) {
    if (entry->prev) {
        entry->prev->next = entry->next;
    } else {
        cache->head = entry->next;
    }
    
    if (entry->next) {
        entry->next->prev = entry->prev;
    } else {
        cache->tail = entry->prev;
    }
    
    free(entry);
    cache->size--;
}

/**
 * @brief Get a file from cache (returns NULL if not found)
 */
file_node_t *cache_get(lru_cache_t *cache, const char *filename) {
    pthread_mutex_lock(&cache->cache_mutex);
    
    cache_entry_t *entry = cache_find_entry(cache, filename);
    if (entry) {
        // Cache hit - move to head and update access time
        cache_move_to_head(cache, entry);
        entry->last_access = time(NULL);
        cache_hits++;
        
        pthread_mutex_unlock(&cache->cache_mutex);
        return entry->file_ptr;
    }
    
    // Cache miss
    cache_misses++;
    pthread_mutex_unlock(&cache->cache_mutex);
    return NULL;
}

/**
 * @brief Put a file into the cache
 */
void cache_put(lru_cache_t *cache, const char *filename, file_node_t *file_ptr) {
    pthread_mutex_lock(&cache->cache_mutex);
    
    // Check if already in cache
    cache_entry_t *existing = cache_find_entry(cache, filename);
    if (existing) {
        // Update and move to head
        existing->file_ptr = file_ptr;
        existing->last_access = time(NULL);
        cache_move_to_head(cache, existing);
        pthread_mutex_unlock(&cache->cache_mutex);
        return;
    }
    
    // Create new entry
    cache_entry_t *new_entry = malloc(sizeof(cache_entry_t));
    strcpy(new_entry->filename, filename);
    new_entry->file_ptr = file_ptr;
    new_entry->last_access = time(NULL);
    new_entry->prev = NULL;
    new_entry->next = cache->head;
    
    if (cache->head) {
        cache->head->prev = new_entry;
    }
    cache->head = new_entry;
    
    if (cache->tail == NULL) {
        cache->tail = new_entry;
    }
    
    cache->size++;
    
    // Evict LRU entry if over capacity
    if (cache->size > cache->capacity) {
        cache_entry_t *lru = cache->tail;
        cache->tail = lru->prev;
        if (cache->tail) {
            cache->tail->next = NULL;
        }
        free(lru);
        cache->size--;
    }
    
    pthread_mutex_unlock(&cache->cache_mutex);
}

/**
 * @brief Invalidate (remove) a file from cache
 */
void cache_invalidate(lru_cache_t *cache, const char *filename) {
    pthread_mutex_lock(&cache->cache_mutex);
    
    cache_entry_t *entry = cache_find_entry(cache, filename);
    if (entry) {
        cache_remove_entry(cache, entry);
    }
    
    pthread_mutex_unlock(&cache->cache_mutex);
}

// ========== BONUS FEATURE IMPLEMENTATIONS ==========

/**
 * @brief [BONUS] Create a folder in the file system
 */
void handle_createfolder(client_info_t *client, const char *foldername) {
    if (strlen(foldername) == 0) {
        send_simple_reply(client->sock_fd, MSG_ERROR "Folder name required\n", NULL);
        return;
    }
    
    pthread_mutex_lock(&file_map_mutex);
    file_node_t *existing = file_map_find(foldername);
    if (existing) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Folder already exists\n", NULL);
        return;
    }
    
    // Create folder entry
    file_node_t *folder = malloc(sizeof(file_node_t));
    if (!folder) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Memory allocation failed\n", NULL);
        return;
    }
    
    strcpy(folder->filename, foldername);
    strcpy(folder->filepath, foldername);
    strcpy(folder->owner, client->username);
    folder->ss_location = NULL;
    folder->access_list = NULL;
    folder->checkpoints = NULL;
    folder->is_folder = 1;
    folder->num_replicas = 0;
    for (int i = 0; i < 2; i++) folder->replica_ss[i] = NULL;
    
    unsigned long index = hash(foldername);
    folder->next = file_map[index];
    file_map[index] = folder;
    
    pthread_mutex_unlock(&file_map_mutex);
    
    // Actually create the folder on all storage servers
    pthread_mutex_lock(&ss_list_mutex);
    for (int i = 0; i < num_ss; i++) {
        storage_server_t *ss = &active_ss[i];
        if (!ss->is_alive) continue;
        
        // Use existing socket to communicate with SS
        pthread_mutex_lock(&ss->sock_mutex);
        char cmd[512];
        snprintf(cmd, sizeof(cmd), "CREATEFOLDER %s\n", foldername);
        
        if (send(ss->nm_sock_fd, cmd, strlen(cmd), 0) > 0) {
            // Wait for acknowledgment
            char ack[128];
            int n = recv(ss->nm_sock_fd, ack, sizeof(ack) - 1, 0);
            if (n > 0) {
                ack[n] = '\0';
            }
        }
        pthread_mutex_unlock(&ss->sock_mutex);
    }
    pthread_mutex_unlock(&ss_list_mutex);
    
    char msg[256];
    snprintf(msg, sizeof(msg), "Folder created: %s", foldername);
    log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
    
    send_simple_reply(client->sock_fd, MSG_ACK, NULL);
}

/**
 * @brief [BONUS] Move a file to a folder
 */
void handle_move(client_info_t *client, const char *filename, const char *folder) {
    if (strlen(filename) == 0 || strlen(folder) == 0) {
        send_simple_reply(client->sock_fd, MSG_ERROR "Usage: MOVE <file> <folder>\n", NULL);
        return;
    }
    
    pthread_mutex_lock(&file_map_mutex);
    
    file_node_t *file = file_map_find(filename);
    if (!file) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }
    
    if (file->is_folder) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Cannot move a folder\n", NULL);
        return;
    }
    
    // Check if user is owner
    if (strcmp(file->owner, client->username) != 0) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Only owner can move files\n", NULL);
        return;
    }
    
    file_node_t *folder_node = file_map_find(folder);
    if (!folder_node || !folder_node->is_folder) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Folder not found\n", NULL);
        return;
    }
    
    // Store old and new paths
    char old_path[256];
    char new_path[256];
    
    // Old path is the current filepath (could be just filename or full path)
    strncpy(old_path, file->filepath, sizeof(old_path));
    
    // New path includes folder
    snprintf(new_path, sizeof(new_path), "%s/%s", folder, filename);
    
    storage_server_t *ss = file->ss_location;
    
    // Update filepath in Name Server
    snprintf(file->filepath, sizeof(file->filepath), "%s", new_path);
    
    pthread_mutex_unlock(&file_map_mutex);
    
    // Actually move the file on the Storage Server
    if (ss && ss->is_alive) {
        pthread_mutex_lock(&ss->sock_mutex);
        char cmd[512];
        snprintf(cmd, sizeof(cmd), "MOVEFILE %s %s\n", old_path, new_path);
        
        if (send(ss->nm_sock_fd, cmd, strlen(cmd), 0) > 0) {
            char ack[128];
            int n = recv(ss->nm_sock_fd, ack, sizeof(ack) - 1, 0);
            if (n > 0) {
                ack[n] = '\0';
            }
        }
        pthread_mutex_unlock(&ss->sock_mutex);
        
        // Also move on replica servers
        pthread_mutex_lock(&file_map_mutex);
        file_node_t *f = file_map_find(filename);
        if (f) {
            for (int i = 0; i < 2; i++) {
                if (f->replica_ss[i] && f->replica_ss[i]->is_alive) {
                    storage_server_t *replica = f->replica_ss[i];
                    pthread_mutex_lock(&replica->sock_mutex);
                    send(replica->nm_sock_fd, cmd, strlen(cmd), 0);
                    char ack2[128];
                    recv(replica->nm_sock_fd, ack2, sizeof(ack2) - 1, 0);
                    pthread_mutex_unlock(&replica->sock_mutex);
                }
            }
        }
        pthread_mutex_unlock(&file_map_mutex);
    }
    
    char msg[256];
    snprintf(msg, sizeof(msg), "Moved file %s to folder %s", filename, folder);
    log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
    
    send_simple_reply(client->sock_fd, MSG_ACK, NULL);
}

/**
 * @brief [BONUS] View all files in a folder
 */
void handle_viewfolder(client_info_t *client, const char *folder) {
    if (strlen(folder) == 0) {
        send_simple_reply(client->sock_fd, MSG_ERROR "Folder name required\n", NULL);
        return;
    }
    
    pthread_mutex_lock(&file_map_mutex);
    
    file_node_t *folder_node = file_map_find(folder);
    if (!folder_node || !folder_node->is_folder) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Folder not found\n", NULL);
        return;
    }
    
    char buffer[BUFFER_SIZE * 2];
    strcpy(buffer, MSG_DATA_START);
    char header[128];
    snprintf(header, sizeof(header), "Contents of folder '%s':\n", folder);
    strcat(buffer, header);
    
    int count = 0;
    for (int i = 0; i < HASH_MAP_SIZE; i++) {
        file_node_t *node = file_map[i];
        while (node) {
            if (!node->is_folder && strstr(node->filepath, folder) == node->filepath) {
                char line[256];
                snprintf(line, sizeof(line), "  - %s (owner: %s)\n", 
                        node->filename, node->owner);
                strcat(buffer, line);
                count++;
            }
            node = node->next;
        }
    }
    
    if (count == 0) {
        strcat(buffer, "  (empty)\n");
    }
    
    strcat(buffer, MSG_DATA_END);
    pthread_mutex_unlock(&file_map_mutex);
    
    send(client->sock_fd, buffer, strlen(buffer), 0);
    
    char msg[256];
    snprintf(msg, sizeof(msg), "Viewed folder: %s (%d files)", folder, count);
    log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
}

/**
 * @brief [BONUS] Create a checkpoint for a file
 */
void handle_checkpoint(client_info_t *client, const char *filename, const char *tag) {
    if (strlen(filename) == 0 || strlen(tag) == 0) {
        send_simple_reply(client->sock_fd, MSG_ERROR "Usage: CHECKPOINT <file> <tag>\n", NULL);
        return;
    }
    
    pthread_mutex_lock(&file_map_mutex);
    file_node_t *file = file_map_find(filename);
    if (!file) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }
    
    // Check if user has write permission
    if (!check_permission(client->username, file, 'W')) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Write permission required\n", NULL);
        return;
    }
    
    // Check if tag already exists
    checkpoint_t *cp = file->checkpoints;
    while (cp) {
        if (strcmp(cp->tag, tag) == 0) {
            pthread_mutex_unlock(&file_map_mutex);
            send_simple_reply(client->sock_fd, MSG_ERROR "Checkpoint tag already exists\n", NULL);
            return;
        }
        cp = cp->next;
    }
    
    storage_server_t *ss = file->ss_location;
    pthread_mutex_unlock(&file_map_mutex);
    
    // Send checkpoint command to SS
    char ss_cmd[256];
    snprintf(ss_cmd, sizeof(ss_cmd), "CHECKPOINT %s %s\n", filename, tag);
    
    pthread_mutex_lock(&ss->sock_mutex);
    if (send(ss->nm_sock_fd, ss_cmd, strlen(ss_cmd), 0) < 0) {
        pthread_mutex_unlock(&ss->sock_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "SS communication failed\n", NULL);
        return;
    }
    
    char ss_reply[BUFFER_SIZE];
    if (recv(ss->nm_sock_fd, ss_reply, BUFFER_SIZE - 1, 0) <= 0) {
        pthread_mutex_unlock(&ss->sock_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "SS communication failed\n", NULL);
        return;
    }
    pthread_mutex_unlock(&ss->sock_mutex);
    
    if (strncmp(ss_reply, MSG_ACK, strlen(MSG_ACK)) == 0) {
        // Add checkpoint to list
        pthread_mutex_lock(&file_map_mutex);
        checkpoint_t *new_cp = malloc(sizeof(checkpoint_t));
        if (new_cp) {
            strcpy(new_cp->tag, tag);
            new_cp->created_at = time(NULL);
            new_cp->next = file->checkpoints;
            file->checkpoints = new_cp;
        }
        pthread_mutex_unlock(&file_map_mutex);
        
        char msg[256];
        snprintf(msg, sizeof(msg), "Checkpoint created: %s for file %s", tag, filename);
        log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
        
        send_simple_reply(client->sock_fd, MSG_ACK, NULL);
    } else {
        send_simple_reply(client->sock_fd, MSG_ERROR "Checkpoint creation failed\n", NULL);
    }
}

/**
 * @brief [BONUS] View a checkpoint's content
 */
void handle_viewcheckpoint(client_info_t *client, const char *filename, const char *tag) {
    if (strlen(filename) == 0 || strlen(tag) == 0) {
        send_simple_reply(client->sock_fd, MSG_ERROR "Usage: VIEWCHECKPOINT <file> <tag>\n", NULL);
        return;
    }
    
    pthread_mutex_lock(&file_map_mutex);
    file_node_t *file = file_map_find(filename);
    if (!file) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }
    
    // Check if checkpoint exists
    checkpoint_t *cp = file->checkpoints;
    int found = 0;
    while (cp) {
        if (strcmp(cp->tag, tag) == 0) {
            found = 1;
            break;
        }
        cp = cp->next;
    }
    
    if (!found) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Checkpoint not found\n", NULL);
        return;
    }
    
    storage_server_t *ss = file->ss_location;
    pthread_mutex_unlock(&file_map_mutex);
    
    // Redirect client to SS for viewing checkpoint
    char redirect_msg[256];
    snprintf(redirect_msg, sizeof(redirect_msg), "%s %s %d\nVIEWCHECKPOINT %s %s\n", 
             MSG_OK_GOTO, ss->ip, ss->client_port, filename, tag);
    send(client->sock_fd, redirect_msg, strlen(redirect_msg), 0);
    
    char msg[256];
    snprintf(msg, sizeof(msg), "View checkpoint: %s for file %s", tag, filename);
    log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
}

/**
 * @brief [BONUS] Revert a file to a checkpoint
 */
void handle_revert(client_info_t *client, const char *filename, const char *tag) {
    if (strlen(filename) == 0 || strlen(tag) == 0) {
        send_simple_reply(client->sock_fd, MSG_ERROR "Usage: REVERT <file> <tag>\n", NULL);
        return;
    }
    
    pthread_mutex_lock(&file_map_mutex);
    file_node_t *file = file_map_find(filename);
    if (!file) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }
    
    // Check write permission
    if (!check_permission(client->username, file, 'W')) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Write permission required\n", NULL);
        return;
    }
    
    // Check if checkpoint exists
    checkpoint_t *cp = file->checkpoints;
    int found = 0;
    while (cp) {
        if (strcmp(cp->tag, tag) == 0) {
            found = 1;
            break;
        }
        cp = cp->next;
    }
    
    if (!found) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Checkpoint not found\n", NULL);
        return;
    }
    
    storage_server_t *ss = file->ss_location;
    pthread_mutex_unlock(&file_map_mutex);
    
    // Send revert command to SS
    char ss_cmd[256];
    snprintf(ss_cmd, sizeof(ss_cmd), "REVERT %s %s\n", filename, tag);
    
    pthread_mutex_lock(&ss->sock_mutex);
    if (send(ss->nm_sock_fd, ss_cmd, strlen(ss_cmd), 0) < 0) {
        pthread_mutex_unlock(&ss->sock_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "SS communication failed\n", NULL);
        return;
    }
    
    char ss_reply[BUFFER_SIZE];
    if (recv(ss->nm_sock_fd, ss_reply, BUFFER_SIZE - 1, 0) <= 0) {
        pthread_mutex_unlock(&ss->sock_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "SS communication failed\n", NULL);
        return;
    }
    pthread_mutex_unlock(&ss->sock_mutex);
    
    if (strncmp(ss_reply, MSG_ACK, strlen(MSG_ACK)) == 0) {
        char msg[256];
        snprintf(msg, sizeof(msg), "Reverted file %s to checkpoint %s", filename, tag);
        log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
        
        send_simple_reply(client->sock_fd, MSG_ACK, NULL);
    } else {
        send_simple_reply(client->sock_fd, MSG_ERROR "Revert failed\n", NULL);
    }
}

/**
 * @brief [BONUS] List all checkpoints for a file
 */
void handle_listcheckpoints(client_info_t *client, const char *filename) {
    if (strlen(filename) == 0) {
        send_simple_reply(client->sock_fd, MSG_ERROR "Filename required\n", NULL);
        return;
    }
    
    pthread_mutex_lock(&file_map_mutex);
    file_node_t *file = file_map_find(filename);
    if (!file) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }
    
    char buffer[BUFFER_SIZE];
    strcpy(buffer, MSG_DATA_START);
    char header[128];
    snprintf(header, sizeof(header), "Checkpoints for '%s':\n", filename);
    strcat(buffer, header);
    
    int count = 0;
    checkpoint_t *cp = file->checkpoints;
    while (cp) {
        char line[256];
        char time_str[64];
        struct tm *tm_info = localtime(&cp->created_at);
        strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S", tm_info);
        
        snprintf(line, sizeof(line), "  - %s (created: %s)\n", cp->tag, time_str);
        strcat(buffer, line);
        count++;
        cp = cp->next;
    }
    
    if (count == 0) {
        strcat(buffer, "  (no checkpoints)\n");
    }
    
    strcat(buffer, MSG_DATA_END);
    pthread_mutex_unlock(&file_map_mutex);
    
    send(client->sock_fd, buffer, strlen(buffer), 0);
    
    char msg[256];
    snprintf(msg, sizeof(msg), "Listed %d checkpoints for file %s", count, filename);
    log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
}

/**
 * @brief [BONUS] Request access to a file
 */
void handle_requestaccess(client_info_t *client, const char *filename, char perm) {
    if (strlen(filename) == 0) {
        send_simple_reply(client->sock_fd, MSG_ERROR "Usage: REQUESTACCESS <file> -R/-W\n", NULL);
        return;
    }
    
    pthread_mutex_lock(&file_map_mutex);
    file_node_t *file = file_map_find(filename);
    if (!file) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }
    
    // Check if already has access
    if (strcmp(file->owner, client->username) == 0) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "You already own this file\n", NULL);
        return;
    }
    
    for (file_access_t *acc = file->access_list; acc != NULL; acc = acc->next) {
        if (strcmp(acc->username, client->username) == 0) {
            pthread_mutex_unlock(&file_map_mutex);
            send_simple_reply(client->sock_fd, MSG_ERROR "You already have access\n", NULL);
            return;
        }
    }
    pthread_mutex_unlock(&file_map_mutex);
    
    // Add to request queue
    pthread_mutex_lock(&access_requests_mutex);
    
    // Check if exact same request already exists (same user, file, permission)
    access_request_t *req = access_requests_head;
    while (req) {
        if (strcmp(req->username, client->username) == 0 && 
            strcmp(req->filename, filename) == 0 &&
            req->requested_perm == perm) {
            pthread_mutex_unlock(&access_requests_mutex);
            send_simple_reply(client->sock_fd, MSG_ERROR "Request already pending\n", NULL);
            return;
        }
        req = req->next;
    }
    
    // Create new request
    access_request_t *new_req = malloc(sizeof(access_request_t));
    if (!new_req) {
        pthread_mutex_unlock(&access_requests_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Memory allocation failed\n", NULL);
        return;
    }
    
    strcpy(new_req->username, client->username);
    strcpy(new_req->filename, filename);
    new_req->requested_perm = perm;
    new_req->request_time = time(NULL);
    new_req->next = access_requests_head;
    access_requests_head = new_req;
    
    pthread_mutex_unlock(&access_requests_mutex);
    
    char msg[256];
    snprintf(msg, sizeof(msg), "Access request: %s for file %s (%c)", 
             client->username, filename, perm);
    log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
    
    send_simple_reply(client->sock_fd, MSG_ACK, NULL);
}

/**
 * @brief [BONUS] View pending access requests (for file owners)
 */
void handle_viewrequests(client_info_t *client) {
    char buffer[BUFFER_SIZE * 2];
    strcpy(buffer, MSG_DATA_START);
    strcat(buffer, "Pending access requests for your files:\n");
    
    pthread_mutex_lock(&access_requests_mutex);
    pthread_mutex_lock(&file_map_mutex);
    
    int count = 0;
    int req_id = 1;
    access_request_t *req = access_requests_head;
    while (req) {
        file_node_t *file = file_map_find(req->filename);
        if (file && strcmp(file->owner, client->username) == 0) {
            char line[256];
            char time_str[64];
            struct tm *tm_info = localtime(&req->request_time);
            strftime(time_str, sizeof(time_str), "%Y-%m-%d %H:%M:%S", tm_info);
            
            snprintf(line, sizeof(line), "  [%d] %s requests %c access to %s (%s)\n",
                    req_id, req->username, req->requested_perm, req->filename, time_str);
            strcat(buffer, line);
            count++;
        }
        req = req->next;
        req_id++;
    }
    
    pthread_mutex_unlock(&file_map_mutex);
    pthread_mutex_unlock(&access_requests_mutex);
    
    if (count == 0) {
        strcat(buffer, "  (no pending requests)\n");
    }
    
    strcat(buffer, MSG_DATA_END);
    send(client->sock_fd, buffer, strlen(buffer), 0);
    
    char msg[256];
    snprintf(msg, sizeof(msg), "Viewed %d access requests", count);
    log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
}

/**
 * @brief [BONUS] Approve an access request
 */
void handle_approverequest(client_info_t *client, const char *username, const char *filename, char perm) {
    if (strlen(username) == 0 || strlen(filename) == 0) {
        send_simple_reply(client->sock_fd, MSG_ERROR "Usage: APPROVEREQUEST <user> <file> -R/-W\n", NULL);
        return;
    }
    
    pthread_mutex_lock(&file_map_mutex);
    file_node_t *file = file_map_find(filename);
    if (!file) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }
    
    // Check if client is owner
    if (strcmp(file->owner, client->username) != 0) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Only owner can approve requests\n", NULL);
        return;
    }
    
    // Find and remove request
    pthread_mutex_lock(&access_requests_mutex);
    access_request_t *req = access_requests_head;
    access_request_t *prev = NULL;
    int found = 0;
    
    while (req) {
        if (strcmp(req->username, username) == 0 && strcmp(req->filename, filename) == 0) {
            found = 1;
            if (prev) {
                prev->next = req->next;
            } else {
                access_requests_head = req->next;
            }
            free(req);
            break;
        }
        prev = req;
        req = req->next;
    }
    pthread_mutex_unlock(&access_requests_mutex);
    
    if (!found) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Request not found\n", NULL);
        return;
    }
    
    // Grant access
    file_access_t *new_access = malloc(sizeof(file_access_t));
    if (!new_access) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Memory allocation failed\n", NULL);
        return;
    }
    
    strcpy(new_access->username, username);
    new_access->permissions = perm;
    new_access->next = file->access_list;
    file->access_list = new_access;
    
    pthread_mutex_unlock(&file_map_mutex);
    
    char msg[256];
    snprintf(msg, sizeof(msg), "Approved: %s granted %c access to %s", username, perm, filename);
    log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
    
    send_simple_reply(client->sock_fd, MSG_ACK, NULL);
}

/**
 * @brief [BONUS] Deny an access request
 */
void handle_denyrequest(client_info_t *client, const char *username, const char *filename) {
    if (strlen(username) == 0 || strlen(filename) == 0) {
        send_simple_reply(client->sock_fd, MSG_ERROR "Usage: DENYREQUEST <user> <file>\n", NULL);
        return;
    }
    
    pthread_mutex_lock(&file_map_mutex);
    file_node_t *file = file_map_find(filename);
    if (!file) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "File not found\n", NULL);
        return;
    }
    
    // Check if client is owner
    if (strcmp(file->owner, client->username) != 0) {
        pthread_mutex_unlock(&file_map_mutex);
        send_simple_reply(client->sock_fd, MSG_ERROR "Only owner can deny requests\n", NULL);
        return;
    }
    pthread_mutex_unlock(&file_map_mutex);
    
    // Find and remove request
    pthread_mutex_lock(&access_requests_mutex);
    access_request_t *req = access_requests_head;
    access_request_t *prev = NULL;
    int found = 0;
    
    while (req) {
        if (strcmp(req->username, username) == 0 && strcmp(req->filename, filename) == 0) {
            found = 1;
            if (prev) {
                prev->next = req->next;
            } else {
                access_requests_head = req->next;
            }
            free(req);
            break;
        }
        prev = req;
        req = req->next;
    }
    pthread_mutex_unlock(&access_requests_mutex);
    
    if (!found) {
        send_simple_reply(client->sock_fd, MSG_ERROR "Request not found\n", NULL);
        return;
    }
    
    char msg[256];
    snprintf(msg, sizeof(msg), "Denied: %s's request for %s", username, filename);
    log_message(nm_log_file, "NM", "INFO", client->username, NULL, 0, msg);
    
    send_simple_reply(client->sock_fd, MSG_ACK, NULL);
}

/**
 * @brief [BONUS] Replicate file data to backup storage servers (asynchronous)
 */
void replicate_file_to_backups(file_node_t *file, const char *operation) {
    if (!file || file->num_replicas == 0) return;
    
    char msg[256];
    snprintf(msg, sizeof(msg), "Replicating operation '%s' for file %s to %d backups",
             operation, file->filename, file->num_replicas);
    log_message(nm_log_file, "NM", "INFO", NULL, NULL, 0, msg);
    
    // In a real implementation, this would spawn async threads to replicate
    // For simplicity, we'll just log it
    for (int i = 0; i < file->num_replicas; i++) {
        if (file->replica_ss[i] && file->replica_ss[i]->is_alive) {
            char rep_msg[256];
            snprintf(rep_msg, sizeof(rep_msg), "Would replicate to %s:%d",
                    file->replica_ss[i]->ip, file->replica_ss[i]->client_port);
            log_message(nm_log_file, "NM", "DEBUG", NULL, NULL, 0, rep_msg);
        }
    }
}

/**
 * @brief [BONUS] Heartbeat monitor thread for fault tolerance
 */
void *heartbeat_monitor(void *arg) {
    (void)arg; // Unused
    
    while (1) {
        sleep(10); // Check every 10 seconds
        
        pthread_mutex_lock(&ss_list_mutex);
        time_t now = time(NULL);
        
        for (int i = 0; i < num_ss; i++) {
            storage_server_t *ss = &active_ss[i];
            
            // Check if heartbeat is stale (no response in 30 seconds)
            if (ss->is_alive && (now - ss->last_heartbeat) > 30) {
                ss->is_alive = 0;
                
                char msg[256];
                snprintf(msg, sizeof(msg), "Storage Server %s:%d marked as DEAD (no heartbeat)",
                        ss->ip, ss->client_port);
                log_message(nm_log_file, "NM", "ERROR", NULL, ss->ip, ss->client_port, msg);
                
                // In a real implementation, we would:
                // 1. Mark files as needing failover
                // 2. Redirect clients to replica servers
                // 3. Initiate recovery procedures
            }
        }
        
        pthread_mutex_unlock(&ss_list_mutex);
    }
    
    return NULL;
}