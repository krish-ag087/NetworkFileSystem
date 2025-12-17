#include "common.h"
#include <stdlib.h>
#include <ctype.h>
#include <dirent.h>
#include <sys/stat.h>
#include <errno.h>

// Global mutex to protect all file I/O operations
pthread_mutex_t file_system_mutex = PTHREAD_MUTEX_INITIALIZER;

// Logging
FILE *ss_log_file = NULL;

// Global storage server port (can be overridden)
int g_ss_port = SS_LISTEN_PORT;

// Sentence lock structure
typedef struct {
    char filename[256];
    int original_sentence_num;      // Original sentence number when locked
    char original_content[1024];     // Original sentence content for tracking
    pthread_mutex_t lock;
    int in_use;
} sentence_lock_t;

#define MAX_SENTENCE_LOCKS 100
sentence_lock_t sentence_locks[MAX_SENTENCE_LOCKS];
pthread_mutex_t sentence_locks_mutex = PTHREAD_MUTEX_INITIALIZER;

// --- Function Prototypes ---

// Thread for listening to Client connections
void *run_client_listener(void *arg);
// Thread for handling a single Client
void *handle_client_connection(void *client_sock_ptr);
// Main thread loop: listens for commands from NM
void listen_for_nm_commands(int nm_sock);

// Helper functions for sentence/word parsing
char** split_into_sentences(const char* content, int* num_sentences);
char** split_sentence_into_words(const char* sentence, int* num_words);
char* join_words_to_sentence(char** words, int num_words);
char* join_sentences(char** sentences, int num_sentences);
void free_string_array(char** array, int count);
int is_sentence_delimiter(char c);

// Sentence locking
int acquire_sentence_lock(const char* filename, int sentence_num, const char* sentence_content);
void release_sentence_lock_by_id(int lock_id);
int find_locked_sentence_position(int lock_id, char** sentences, int num_sentences);

// File operation handlers (called by client handler)
void do_read(int sock, const char *filename);
void do_checkpoint(int sock, const char *filename, const char *tag);
void do_viewcheckpoint(int sock, const char *filename, const char *tag);
void do_revert(int sock, const char *filename, const char *tag);
void do_stream(int sock, const char *filename);
void do_write(int sock, const char *filename, const char *cmd);
void do_undo(int sock, const char *filename);

// File operation handlers (called by NM listener)
void do_create(int nm_sock, const char *filename);
void do_delete(int nm_sock, const char *filename);
void do_internal_fetch(int nm_sock, const char *filename);
void do_info(int nm_sock, const char *filename);

// --- Helper Functions ---

/**
 * @brief Discover all .txt files in current directory
 * @param file_list Output buffer for space-separated file list
 * @param buffer_size Size of file_list buffer
 */
void discover_txt_files(char *file_list, size_t buffer_size) {
    DIR *dir;
    struct dirent *entry;
    
    file_list[0] = '\0';
    
    dir = opendir(".");
    if (dir == NULL) {
        perror("SS: Cannot open current directory");
        return;
    }
    
    int first = 1;
    while ((entry = readdir(dir)) != NULL) {
        // Skip hidden files and directories
        if (entry->d_name[0] == '.') continue;
        
        // Check if file ends with .txt
        size_t len = strlen(entry->d_name);
        if (len > 4 && strcmp(entry->d_name + len - 4, ".txt") == 0) {
            // Skip backup files
            if (len > 8 && strcmp(entry->d_name + len - 8, ".txt.bak") == 0) continue;
            
            // Add to list
            if (!first) {
                strncat(file_list, " ", buffer_size - strlen(file_list) - 1);
            }
            strncat(file_list, entry->d_name, buffer_size - strlen(file_list) - 1);
            first = 0;
        }
    }
    
    closedir(dir);
    
    if (file_list[0] == '\0') {
        printf("SS: Warning - No .txt files found in current directory\n");
    } else {
        printf("SS: Discovered files: %s\n", file_list);
    }
}

/**
 * @brief Check if a character is a sentence delimiter
 */
int is_sentence_delimiter(char c) {
    return (c == '.' || c == '!' || c == '?');
}

/**
 * @brief Free a dynamically allocated string array
 */
void free_string_array(char** array, int count) {
    if (!array) return;
    for (int i = 0; i < count; i++) {
        if (array[i]) free(array[i]);
    }
    free(array);
}

/**
 * @brief Split content into sentences based on delimiters (. ! ?)
 */
char** split_into_sentences(const char* content, int* num_sentences) {
    if (!content || strlen(content) == 0) {
        *num_sentences = 0;
        return NULL;
    }
    
    // Count sentences first
    int count = 0;
    int in_sentence = 0;
    for (int i = 0; content[i]; i++) {
        if (!isspace(content[i])) {
            in_sentence = 1;
        }
        if (is_sentence_delimiter(content[i])) {
            if (in_sentence) count++;
            in_sentence = 0;
        }
    }
    // If there's content without a delimiter at the end, count it as a sentence
    if (in_sentence) count++;
    
    if (count == 0) {
        *num_sentences = 0;
        return NULL;
    }
    
    // Allocate array for sentences
    char** sentences = malloc(sizeof(char*) * count);
    
    // Extract sentences
    int sent_idx = 0;
    int start = 0;
    in_sentence = 0;
    
    for (int i = 0; content[i]; i++) {
        if (!isspace(content[i]) && !in_sentence) {
            start = i;
            in_sentence = 1;
        }
        
        if (is_sentence_delimiter(content[i]) && in_sentence) {
            int len = i - start + 1;
            sentences[sent_idx] = malloc(len + 1);
            strncpy(sentences[sent_idx], content + start, len);
            sentences[sent_idx][len] = '\0';
            sent_idx++;
            in_sentence = 0;
        }
    }
    
    // Handle last sentence without delimiter
    if (in_sentence) {
        int len = strlen(content) - start;
        sentences[sent_idx] = malloc(len + 1);
        strcpy(sentences[sent_idx], content + start);
        // Trim trailing whitespace
        int end = strlen(sentences[sent_idx]) - 1;
        while (end >= 0 && isspace(sentences[sent_idx][end])) {
            sentences[sent_idx][end] = '\0';
            end--;
        }
        sent_idx++;
    }
    
    *num_sentences = sent_idx;
    return sentences;
}

/**
 * @brief Split a sentence into words
 */
char** split_sentence_into_words(const char* sentence, int* num_words) {
    if (!sentence || strlen(sentence) == 0) {
        *num_words = 0;
        return NULL;
    }
    
    // Count words
    int count = 0;
    int in_word = 0;
    for (int i = 0; sentence[i]; i++) {
        if (!isspace(sentence[i]) && !is_sentence_delimiter(sentence[i])) {
            if (!in_word) {
                count++;
                in_word = 1;
            }
        } else {
            in_word = 0;
        }
    }
    
    if (count == 0) {
        *num_words = 0;
        return NULL;
    }
    
    // Allocate array
    char** words = malloc(sizeof(char*) * count);
    
    // Extract words
    int word_idx = 0;
    int start = 0;
    in_word = 0;
    
    for (int i = 0; sentence[i]; i++) {
        if (!isspace(sentence[i]) && !is_sentence_delimiter(sentence[i])) {
            if (!in_word) {
                start = i;
                in_word = 1;
            }
        } else {
            if (in_word) {
                int len = i - start;
                words[word_idx] = malloc(len + 1);
                strncpy(words[word_idx], sentence + start, len);
                words[word_idx][len] = '\0';
                word_idx++;
                in_word = 0;
            }
        }
    }
    
    // Handle last word
    if (in_word) {
        int len = strlen(sentence) - start;
        words[word_idx] = malloc(len + 1);
        strncpy(words[word_idx], sentence + start, len);
        words[word_idx][len] = '\0';
        // Remove delimiter if present
        int end = strlen(words[word_idx]) - 1;
        while (end >= 0 && is_sentence_delimiter(words[word_idx][end])) {
            words[word_idx][end] = '\0';
            end--;
        }
        word_idx++;
    }
    
    *num_words = word_idx;
    return words;
}

/**
 * @brief Join words back into a sentence
 */
char* join_words_to_sentence(char** words, int num_words) {
    if (!words || num_words == 0) return strdup("");
    
    // Calculate total length
    int total_len = 0;
    for (int i = 0; i < num_words; i++) {
        total_len += strlen(words[i]) + 1; // +1 for space
    }
    
    char* sentence = malloc(total_len + 1);
    sentence[0] = '\0';
    
    for (int i = 0; i < num_words; i++) {
        strcat(sentence, words[i]);
        if (i < num_words - 1) {
            strcat(sentence, " ");
        }
    }
    
    return sentence;
}

/**
 * @brief Join sentences back into full content
 * Adds proper spacing after sentence delimiters
 */
char* join_sentences(char** sentences, int num_sentences) {
    if (!sentences || num_sentences == 0) return strdup("");
    
    // Calculate total length
    int total_len = 0;
    for (int i = 0; i < num_sentences; i++) {
        total_len += strlen(sentences[i]) + 2; // +2 for potential space after delimiter
    }
    
    char* content = malloc(total_len + 1);
    content[0] = '\0';
    
    for (int i = 0; i < num_sentences; i++) {
        strcat(content, sentences[i]);
        
        // Add space after sentence if not the last one
        if (i < num_sentences - 1) {
            // Check if sentence ends with delimiter
            int len = strlen(sentences[i]);
            if (len > 0 && is_sentence_delimiter(sentences[i][len - 1])) {
                strcat(content, " "); // Space after delimiter for next sentence
            } else {
                strcat(content, " "); // Space between non-delimited parts
            }
        }
    }
    
    return content;
}

/**
 * @brief Acquire a sentence-level lock with content tracking
 * Stores the original sentence content to handle dynamic sentence indices
 */
int acquire_sentence_lock(const char* filename, int sentence_num, const char* sentence_content) {
    pthread_mutex_lock(&sentence_locks_mutex);
    
    // Check if this specific sentence is already locked (by content)
    for (int i = 0; i < MAX_SENTENCE_LOCKS; i++) {
        if (sentence_locks[i].in_use &&
            strcmp(sentence_locks[i].filename, filename) == 0 &&
            strcmp(sentence_locks[i].original_content, sentence_content) == 0) {
            pthread_mutex_unlock(&sentence_locks_mutex);
            return 0; // Already locked
        }
    }
    
    // Find free slot
    for (int i = 0; i < MAX_SENTENCE_LOCKS; i++) {
        if (!sentence_locks[i].in_use) {
            sentence_locks[i].in_use = 1;
            strcpy(sentence_locks[i].filename, filename);
            sentence_locks[i].original_sentence_num = sentence_num;
            strncpy(sentence_locks[i].original_content, sentence_content, 
                    sizeof(sentence_locks[i].original_content) - 1);
            sentence_locks[i].original_content[sizeof(sentence_locks[i].original_content) - 1] = '\0';
            pthread_mutex_init(&sentence_locks[i].lock, NULL);
            pthread_mutex_lock(&sentence_locks[i].lock);
            pthread_mutex_unlock(&sentence_locks_mutex);
            return i + 1; // Return lock ID (1-based, 0 means failure)
        }
    }
    
    pthread_mutex_unlock(&sentence_locks_mutex);
    return 0; // No free slots
}

/**
 * @brief Release a sentence-level lock by lock ID
 */
void release_sentence_lock_by_id(int lock_id) {
    if (lock_id <= 0 || lock_id > MAX_SENTENCE_LOCKS) return;
    
    int i = lock_id - 1; // Convert to 0-based index
    pthread_mutex_lock(&sentence_locks_mutex);
    
    if (sentence_locks[i].in_use) {
        pthread_mutex_unlock(&sentence_locks[i].lock);
        pthread_mutex_destroy(&sentence_locks[i].lock);
        sentence_locks[i].in_use = 0;
        memset(sentence_locks[i].original_content, 0, sizeof(sentence_locks[i].original_content));
    }
    
    pthread_mutex_unlock(&sentence_locks_mutex);
}

/**
 * @brief Find current position of a locked sentence by lock ID
 * Returns the current sentence index, or -1 if not found
 */
int find_locked_sentence_position(int lock_id, char** sentences, int num_sentences) {
    if (lock_id <= 0 || lock_id > MAX_SENTENCE_LOCKS) return -1;
    
    int i = lock_id - 1;
    pthread_mutex_lock(&sentence_locks_mutex);
    
    if (!sentence_locks[i].in_use) {
        pthread_mutex_unlock(&sentence_locks_mutex);
        return -1;
    }
    
    char original_content[1024];
    strncpy(original_content, sentence_locks[i].original_content, sizeof(original_content));
    pthread_mutex_unlock(&sentence_locks_mutex);
    
    // Find this sentence in the current sentences array
    for (int j = 0; j < num_sentences; j++) {
        if (strcmp(sentences[j], original_content) == 0) {
            return j;
        }
    }
    
    // If not found by exact match, return the original position
    // (might have been modified by this user already)
    return sentence_locks[i].original_sentence_num;
}

int main(int argc, char *argv[]) {
    int nm_sock;
    struct sockaddr_in nm_addr;
    char buffer[BUFFER_SIZE];
    pthread_t listener_tid;

    // Parse command-line argument for port (optional)
    if (argc > 1) {
        int port = atoi(argv[1]);
        if (port > 1024 && port < 65536) {
            g_ss_port = port;
        } else {
            fprintf(stderr, "Invalid port number. Using default: %d\n", SS_LISTEN_PORT);
        }
    } else {
        // Try environment variable
        char *port_env = getenv("SS_PORT");
        if (port_env) {
            int port = atoi(port_env);
            if (port > 1024 && port < 65536) {
                g_ss_port = port;
            }
        }
    }

    // Initialize log file
    ss_log_file = fopen("ss.log", "a");
    if (!ss_log_file) {
        fprintf(stderr, "Warning: Could not open ss.log for logging\n");
    }
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, "Storage Server starting...");

    // Get our local IP address
    char local_ip[32];
    get_local_ip(local_ip, sizeof(local_ip));
    printf("SS: Storage Server IP: %s\n", local_ip);
    
    // Get Name Server IP (from environment or use default)
    char nm_ip[32];
    get_nm_ip(nm_ip, sizeof(nm_ip));
    printf("SS: Will connect to Name Server at %s:%d\n", nm_ip, NM_PORT);

    // --- 1. Connect to Name Server (Phase 1) ---
    if ((nm_sock = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        die("socket() failed");
    }

    memset(&nm_addr, 0, sizeof(nm_addr));
    nm_addr.sin_family = AF_INET;
    nm_addr.sin_port = htons(NM_PORT);
    if (inet_pton(AF_INET, nm_ip, &nm_addr.sin_addr) <= 0) {
        die("inet_pton() failed");
    }

    if (connect(nm_sock, (struct sockaddr *)&nm_addr, sizeof(nm_addr)) < 0) {
        die("connect() to Name Server failed");
    }
    
    char msg[256];
    snprintf(msg, sizeof(msg), "Connected to Name Server at %s:%d", nm_ip, NM_PORT);
    log_message(ss_log_file, "SS", "INFO", NULL, nm_ip, NM_PORT, msg);

    // Discover all .txt files in current directory
    char file_list[BUFFER_SIZE];
    discover_txt_files(file_list, sizeof(file_list));
    
    snprintf(msg, sizeof(msg), "Discovered files: %s", file_list);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);

    // Send INIT_SS message with discovered file list
    // Use our local_ip and configured port
    snprintf(buffer, BUFFER_SIZE, "%s %s %d %s\n",
             MSG_INIT_SS, local_ip, g_ss_port, file_list);

    if (send(nm_sock, buffer, strlen(buffer), 0) < 0) {
        die("send() to NM failed");
    }
    
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, "Sent registration to NM");

    memset(buffer, 0, BUFFER_SIZE);
    if (recv(nm_sock, buffer, BUFFER_SIZE - 1, 0) <= 0) {
        die("recv() from NM failed");
    }

    if (strncmp(buffer, MSG_ACK, strlen(MSG_ACK)) != 0) {
        fprintf(stderr, "SS: Registration failed: %s\n", buffer);
        close(nm_sock);
        return 1;
    }
    printf("SS: Registration successful!\n");

    // --- 2. Spawn Client Listener Thread (Phase 3) ---
    if (pthread_create(&listener_tid, NULL, run_client_listener, NULL) != 0) {
        die("pthread_create() for listener failed");
    }
    printf("SS: Client listener started on port %d\n", g_ss_port);

    // --- 3. Listen for NM Commands (Main Thread) (Phase 3) ---
    listen_for_nm_commands(nm_sock);

    // --- 4. Cleanup ---
    close(nm_sock);
    pthread_join(listener_tid, NULL); // Wait for listener (won't be reached)
    return 0;
}

/**
 * @brief (Phase 3) Thread main: Listens for commands from the Name Server.
 */
void listen_for_nm_commands(int nm_sock) {
    char buffer[BUFFER_SIZE];
    char command[128], filename[128];

    printf("SS: Listening for commands from NM...\n");
    while (recv(nm_sock, buffer, BUFFER_SIZE - 1, 0) > 0) {
        buffer[BUFFER_SIZE - 1] = '\0'; // Null terminate
        strip_newline(buffer);

        if (sscanf(buffer, "%127s %127s", command, filename) < 2) {
            fprintf(stderr, "SS: Received bad command from NM: %s\n", buffer);
            continue;
        }

        if (strcmp(command, MSG_INTERNAL_CREATE) == 0) {
            do_create(nm_sock, filename);
        } else if (strcmp(command, MSG_INTERNAL_DELETE) == 0) {
            do_delete(nm_sock, filename);
        } else if (strcmp(command, MSG_INTERNAL_FETCH) == 0) {
            do_internal_fetch(nm_sock, filename);
        } else if (strcmp(command, "INFO") == 0) {
            do_info(nm_sock, filename);
        } else if (strcmp(command, "CHECKPOINT") == 0) {
            char tag[64];
            sscanf(buffer, "%*s %*s %63s", tag);
            do_checkpoint(nm_sock, filename, tag);
        } else if (strcmp(command, "REVERT") == 0) {
            char tag[64];
            sscanf(buffer, "%*s %*s %63s", tag);
            do_revert(nm_sock, filename, tag);
        } else if (strcmp(command, "CREATEFOLDER") == 0) {
            // Create physical directory (handle nested paths)
            char path_copy[256];
            strncpy(path_copy, filename, sizeof(path_copy) - 1);
            path_copy[sizeof(path_copy) - 1] = '\0';
            
            // Create parent directories if needed
            char *p = path_copy;
            while (*p) {
                if (*p == '/') {
                    *p = '\0';
                    mkdir(path_copy, 0755);
                    *p = '/';
                }
                p++;
            }
            
            // Create final directory
            if (mkdir(filename, 0755) == 0 || errno == EEXIST) {
                char resp[64];
                snprintf(resp, sizeof(resp), "ACK\n");
                send(nm_sock, resp, strlen(resp), 0);
                printf("SS: Created folder: %s\n", filename);
            } else {
                char resp[128];
                snprintf(resp, sizeof(resp), "ERROR Failed to create folder\n");
                send(nm_sock, resp, strlen(resp), 0);
                fprintf(stderr, "SS: Failed to create folder %s: %s\n", filename, strerror(errno));
            }
        } else if (strcmp(command, "MOVEFILE") == 0) {
            // Move file on disk
            char old_path[256], new_path[256];
            memset(old_path, 0, sizeof(old_path));
            memset(new_path, 0, sizeof(new_path));
            
            if (sscanf(buffer, "%*s %255s %255s", old_path, new_path) == 2) {
                printf("SS: MOVEFILE command: '%s' -> '%s'\n", old_path, new_path);
                
                // Create parent directories for new path
                char path_copy[256];
                strncpy(path_copy, new_path, sizeof(path_copy) - 1);
                path_copy[sizeof(path_copy) - 1] = '\0';
                
                char *last_slash = strrchr(path_copy, '/');
                if (last_slash) {
                    *last_slash = '\0';
                    
                    // Create all parent directories
                    char temp[256] = "";
                    char *token = strtok(path_copy, "/");
                    while (token) {
                        if (strlen(temp) > 0) strcat(temp, "/");
                        strcat(temp, token);
                        mkdir(temp, 0755);
                        token = strtok(NULL, "/");
                    }
                }
                
                // Move the file
                if (rename(old_path, new_path) == 0) {
                    char resp[64];
                    snprintf(resp, sizeof(resp), "ACK\n");
                    send(nm_sock, resp, strlen(resp), 0);
                    printf("SS: Successfully moved file: %s -> %s\n", old_path, new_path);
                } else {
                    char resp[128];
                    snprintf(resp, sizeof(resp), "ERROR Failed to move file\n");
                    send(nm_sock, resp, strlen(resp), 0);
                    fprintf(stderr, "SS: Failed to move file %s to %s: %s\n", old_path, new_path, strerror(errno));
                }
            } else {
                fprintf(stderr, "SS: Invalid MOVEFILE command format: %s\n", buffer);
                char resp[128];
                snprintf(resp, sizeof(resp), "ERROR Invalid MOVEFILE format\n");
                send(nm_sock, resp, strlen(resp), 0);
            }
        } else {
            fprintf(stderr, "SS: Unknown NM command: %s\n", command);
        }
        memset(buffer, 0, BUFFER_SIZE);
    }
    printf("SS: Connection to NM lost. Exiting.\n");
}

/**
 * @brief (Phase 3) Thread main: Listens for and accepts Client connections.
 */
void *run_client_listener(void *arg) {
    int listen_fd, *client_sock_ptr;
    struct sockaddr_in server_addr, client_addr;
    socklen_t client_len = sizeof(client_addr);

    listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) die("socket() for listener failed");

    int opt = 1;
    if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        die("setsockopt() failed");
    }

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(g_ss_port);

    if (bind(listen_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("bind() for listener failed");
        fprintf(stderr, "SS: Port %d is already in use. Try a different port.\n", g_ss_port);
        fprintf(stderr, "SS: Usage: ./storage_server [port] or set SS_PORT environment variable\n");
        exit(1);
    }

    if (listen(listen_fd, 10) < 0) {
        die("listen() for listener failed");
    }

    while (1) {
        client_sock_ptr = malloc(sizeof(int));
        if (client_sock_ptr == NULL) {
            perror("malloc for client sock failed");
            continue;
        }

        *client_sock_ptr = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (*client_sock_ptr < 0) {
            perror("accept() failed");
            free(client_sock_ptr);
            continue;
        }

        printf("SS: Accepted connection from client.\n");

        pthread_t handler_tid;
        if (pthread_create(&handler_tid, NULL, handle_client_connection, client_sock_ptr) != 0) {
            perror("pthread_create() for handler failed");
            close(*client_sock_ptr);
            free(client_sock_ptr);
        }
        pthread_detach(handler_tid); // Don't need to join
    }
    return NULL;
}

/**
 * @brief (Phase 3) Thread main: Handles a single Client connection.
 */
void *handle_client_connection(void *client_sock_ptr) {
    int sock = *(int *)client_sock_ptr;
    free(client_sock_ptr); // Free the malloc'd pointer

    char buffer[BUFFER_SIZE];
    char command[128], filename[128];

    memset(buffer, 0, BUFFER_SIZE);
    if (recv(sock, buffer, BUFFER_SIZE - 1, 0) <= 0) {
        fprintf(stderr, "SS: recv() from client failed.\n");
        close(sock);
        return NULL;
    }
    strip_newline(buffer);

    // Parse command: "CMD <filename> ..."
    sscanf(buffer, "%127s %127s", command, filename);

    if (strcmp(command, "READ") == 0) {
        do_read(sock, filename);
    } else if (strcmp(command, "STREAM") == 0) {
        do_stream(sock, filename);
    } else if (strcmp(command, "WRITE") == 0) {
        do_write(sock, filename, buffer); // Pass full buffer for state
    } else if (strcmp(command, "UNDO") == 0) {
        do_undo(sock, filename);
    } else if (strcmp(command, "VIEWCHECKPOINT") == 0) {
        char tag[64];
        sscanf(buffer, "%*s %*s %63s", tag);
        do_viewcheckpoint(sock, filename, tag);
    } else {
        fprintf(stderr, "SS: Unknown client command: %s\n", buffer);
        send(sock, MSG_ERROR "Unknown command\n", strlen(MSG_ERROR "Unknown command\n"), 0);
    }

    printf("SS: Client operation complete. Closing socket.\n");
    close(sock);
    return NULL;
}

// --- NM-COMMAND HANDLERS ---

void do_create(int nm_sock, const char *filename) {
    char msg[256];
    snprintf(msg, sizeof(msg), "NM Request: CREATE %s", filename);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    pthread_mutex_lock(&file_system_mutex);
    FILE *f = fopen(filename, "w");
    if (f == NULL) {
        log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, "Failed to create file");
        perror("fopen for create failed");
        send(nm_sock, MSG_ERROR "Failed to create file\n", strlen(MSG_ERROR "Failed to create file\n"), 0);
    } else {
        fclose(f);
        char success_msg[256];
        snprintf(success_msg, sizeof(success_msg), "File created successfully: %s", filename);
        log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, success_msg);
        send(nm_sock, MSG_ACK, strlen(MSG_ACK), 0);
    }
    pthread_mutex_unlock(&file_system_mutex);
}

void do_delete(int nm_sock, const char *filename) {
    char msg[256];
    snprintf(msg, sizeof(msg), "NM Request: DELETE %s", filename);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    pthread_mutex_lock(&file_system_mutex);
    if (remove(filename) == 0) {
        snprintf(msg, sizeof(msg), "File deleted successfully: %s", filename);
        log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
        send(nm_sock, MSG_ACK, strlen(MSG_ACK), 0);
    } else {
        log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, "Failed to delete file");
        perror("remove failed");
        send(nm_sock, MSG_ERROR "Failed to delete file\n", strlen(MSG_ERROR "Failed to delete file\n"), 0);
    }
    pthread_mutex_unlock(&file_system_mutex);
}

void do_internal_fetch(int nm_sock, const char *filename) {
    char msg[256];
    snprintf(msg, sizeof(msg), "NM Request: INTERNAL_FETCH %s", filename);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    char file_buffer[BUFFER_SIZE - 128]; // Leave room for headers
    char send_buffer[BUFFER_SIZE];
    
    pthread_mutex_lock(&file_system_mutex);
    FILE *f = fopen(filename, "r");
    if (f == NULL) {
        pthread_mutex_unlock(&file_system_mutex);
        perror("fopen for fetch failed");
        send(nm_sock, MSG_ERROR "File not found\n", strlen(MSG_ERROR "File not found\n"), 0);
        return;
    }
    
    size_t bytes_read = fread(file_buffer, 1, sizeof(file_buffer) - 1, f);
    file_buffer[bytes_read] = '\0';
    fclose(f);
    pthread_mutex_unlock(&file_system_mutex);

    // Send data back (simple, non-streaming)
    snprintf(send_buffer, BUFFER_SIZE, "%s%s\n%s", MSG_DATA_START, file_buffer, MSG_DATA_END);
    send(nm_sock, send_buffer, strlen(send_buffer), 0);
}

void do_info(int nm_sock, const char *filename) {
    char msg[256];
    snprintf(msg, sizeof(msg), "NM Request: INFO %s", filename);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    pthread_mutex_lock(&file_system_mutex);
    
    // Get file stats
    struct stat file_stat;
    if (stat(filename, &file_stat) != 0) {
        pthread_mutex_unlock(&file_system_mutex);
        send(nm_sock, "0|Unknown|Unknown|Unknown|Unknown\n", 35, 0);
        return;
    }
    
    // Format timestamps
    char created[64], modified[64], accessed[64];
    struct tm *tm_info;
    
    tm_info = localtime(&file_stat.st_ctime);
    strftime(created, sizeof(created), "%Y-%m-%d %H:%M", tm_info);
    
    tm_info = localtime(&file_stat.st_mtime);
    strftime(modified, sizeof(modified), "%Y-%m-%d %H:%M", tm_info);
    
    tm_info = localtime(&file_stat.st_atime);
    strftime(accessed, sizeof(accessed), "%Y-%m-%d %H:%M", tm_info);
    
    pthread_mutex_unlock(&file_system_mutex);
    
    // Send: size|created|modified|accessed|accessed_by
    // Note: We don't track "accessed_by" username, so use "system"
    char response[512];
    snprintf(response, sizeof(response), "%lld|%s|%s|%s|system\n",
             (long long)file_stat.st_size, created, modified, accessed);
    
    send(nm_sock, response, strlen(response), 0);
}


// --- CLIENT-COMMAND HANDLERS ---

void do_read(int sock, const char *filename) {
    char buffer[BUFFER_SIZE];
    char msg[256];
    snprintf(msg, sizeof(msg), "Client Request: READ %s", filename);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);

    pthread_mutex_lock(&file_system_mutex);
    FILE *f = fopen(filename, "r");
    if (f == NULL) {
        pthread_mutex_unlock(&file_system_mutex);
        snprintf(msg, sizeof(msg), "READ failed: File '%s' not found", filename);
        log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, msg);
        perror("fopen for read failed");
        send(sock, MSG_ERROR "File not found\n", strlen(MSG_ERROR "File not found\n"), 0);
        send(sock, MSG_STOP, strlen(MSG_STOP), 0);
        return;
    }

    size_t total_bytes = 0;
    size_t bytes_read;
    while ((bytes_read = fread(buffer, 1, BUFFER_SIZE, f)) > 0) {
        send(sock, buffer, bytes_read, 0);
        total_bytes += bytes_read;
    }
    fclose(f);
    pthread_mutex_unlock(&file_system_mutex);

    snprintf(msg, sizeof(msg), "READ completed: %s (%zu bytes sent)", filename, total_bytes);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    send(sock, MSG_STOP, strlen(MSG_STOP), 0);
}

void do_stream(int sock, const char *filename) {
    char msg[256];
    snprintf(msg, sizeof(msg), "Client Request: STREAM %s", filename);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    char word_buffer[128];
    int c, i = 0;
    int word_count = 0;

    pthread_mutex_lock(&file_system_mutex);
    FILE *f = fopen(filename, "r");
    if (f == NULL) {
        pthread_mutex_unlock(&file_system_mutex);
        snprintf(msg, sizeof(msg), "STREAM failed: File '%s' not found", filename);
        log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, msg);
        perror("fopen for stream failed");
        send(sock, MSG_ERROR "File not found\n", strlen(MSG_ERROR "File not found\n"), 0);
        send(sock, MSG_STOP, strlen(MSG_STOP), 0);
        return;
    }

    // Read entire file first to release lock quickly
    char content[BUFFER_SIZE * 4];
    size_t bytes_read = fread(content, 1, sizeof(content) - 1, f);
    content[bytes_read] = '\0';
    fclose(f);
    pthread_mutex_unlock(&file_system_mutex);

    // Stream word by word with 0.1 second delay
    i = 0;
    for (size_t pos = 0; pos < bytes_read; pos++) {
        c = content[pos];
        
        if (c == ' ' || c == '\n' || c == '\t' || c == '.' || c == '!' || c == '?') {
            if (i > 0) { // Send the buffered word
                word_buffer[i] = '\0';
                
                // Send word
                ssize_t sent = send(sock, word_buffer, i, 0);
                if (sent < 0) {
                    snprintf(msg, sizeof(msg), "STREAM interrupted: Connection lost during streaming of %s", filename);
                    log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, msg);
                    return; // Connection lost
                }
                
                word_count++;
                i = 0;
                
                // 0.1 second delay between words
                usleep(100000);
            }
            
            // Send the delimiter/whitespace character itself
            char delim[2] = {(char)c, '\0'};
            if (send(sock, delim, 1, 0) < 0) {
                snprintf(msg, sizeof(msg), "STREAM interrupted: Connection lost during streaming of %s", filename);
                log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, msg);
                return;
            }
        } else {
            if (i < sizeof(word_buffer) - 1) {
                word_buffer[i++] = (char)c;
            }
        }
    }
    
    // Send any remaining buffered word (if file doesn't end with delimiter)
    if (i > 0) {
        word_buffer[i] = '\0';
        if (send(sock, word_buffer, i, 0) < 0) {
            snprintf(msg, sizeof(msg), "STREAM interrupted: Connection lost during streaming of %s", filename);
            log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, msg);
            return;
        }
        word_count++;
    }

    snprintf(msg, sizeof(msg), "STREAM completed: %s (%d words streamed)", filename, word_count);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    send(sock, MSG_STOP, strlen(MSG_STOP), 0);
}

void do_undo(int sock, const char *filename) {
    char msg[256];
    snprintf(msg, sizeof(msg), "Client Request: UNDO %s", filename);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    printf("SS: Client Request: UNDO %s\n", filename);
    char bak_filename[256];
    snprintf(bak_filename, sizeof(bak_filename), "%s.bak", filename);

    pthread_mutex_lock(&file_system_mutex);
    // Swap .bak with current file
    if (rename(bak_filename, filename) == 0) {
        send(sock, MSG_ACK, strlen(MSG_ACK), 0);
        snprintf(msg, sizeof(msg), "UNDO successful: %s", filename);
        log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    } else {
        perror("rename for undo failed");
        send(sock, MSG_ERROR "Undo failed (no backup?)\n", strlen(MSG_ERROR "Undo failed (no backup?)\n"), 0);
        snprintf(msg, sizeof(msg), "UNDO failed: %s (no backup)", filename);
        log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, msg);
    }
    pthread_mutex_unlock(&file_system_mutex);
}

/**
 * @brief (Phase 3) Handles the stateful WRITE ... ETIRW logic.
 * Properly handles sentence and word indexing with backup support.
 */
void do_write(int sock, const char *filename, const char *cmd) {
    char msg[256];
    snprintf(msg, sizeof(msg), "Client Request: WRITE %s", filename);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    char buffer[BUFFER_SIZE];
    
    // Parse sentence number from cmd: "WRITE filename sentence_num"
    char temp_cmd[1024];
    strncpy(temp_cmd, cmd, sizeof(temp_cmd) - 1);
    temp_cmd[sizeof(temp_cmd) - 1] = '\0';
    
    char *token = strtok(temp_cmd, " \n");  // WRITE
    token = strtok(NULL, " \n");            // filename
    token = strtok(NULL, " \n");            // sentence_num
    
    if (!token) {
        snprintf(buffer, sizeof(buffer), "%s Invalid WRITE format. Use: WRITE <filename> <sentence_num>\n", MSG_ERROR);
        send(sock, buffer, strlen(buffer), 0);
        return;
    }
    
    int sentence_num = atoi(token);
    
    // Create backup
    char backup_file[512];
    snprintf(backup_file, sizeof(backup_file), "%s.bak", filename);
    
    FILE *orig = fopen(filename, "r");
    if (!orig) {
        snprintf(buffer, sizeof(buffer), "%s File not found\n", MSG_ERROR);
        send(sock, buffer, strlen(buffer), 0);
        return;
    }
    
    FILE *bak = fopen(backup_file, "w");
    if (!bak) {
        fclose(orig);
        snprintf(buffer, sizeof(buffer), "%s Cannot create backup\n", MSG_ERROR);
        send(sock, buffer, strlen(buffer), 0);
        return;
    }
    
    char ch;
    while ((ch = fgetc(orig)) != EOF) {
        fputc(ch, bak);
    }
    fclose(orig);
    fclose(bak);
    
    // Read entire file
    FILE *fp = fopen(filename, "r");
    if (!fp) {
        snprintf(buffer, sizeof(buffer), "%s Cannot open file\n", MSG_ERROR);
        send(sock, buffer, strlen(buffer), 0);
        return;
    }
    
    char content[BUFFER_SIZE * 4] = {0};
    size_t bytes_read = fread(content, 1, sizeof(content) - 1, fp);
    content[bytes_read] = '\0';
    fclose(fp);
    
    // Split into sentences
    int num_sentences = 0;
    char** sentences = split_into_sentences(content, &num_sentences);
    
    // Handle empty file - allow creating first sentence at position 0
    if (num_sentences == 0) {
        if (sentence_num != 0) {
            free_string_array(sentences, num_sentences);
            snprintf(buffer, sizeof(buffer), "%s File is empty. You can only write to sentence 0.\n", MSG_ERROR);
            send(sock, buffer, strlen(buffer), 0);
            return;
        }
        // Create a single empty sentence for the user to edit
        num_sentences = 1;
        sentences = (char**)malloc(sizeof(char*));
        sentences[0] = strdup("");
    } else {
        // Validate sentence number for non-empty files
        if (sentence_num < 0 || sentence_num >= num_sentences) {
            free_string_array(sentences, num_sentences);
            snprintf(buffer, sizeof(buffer), "%s Invalid sentence number. Valid range: 0-%d\n", 
                     MSG_ERROR, num_sentences - 1);
            send(sock, buffer, strlen(buffer), 0);
            return;
        }
    }
    
    // Acquire sentence-level lock with original content
    int lock_id = acquire_sentence_lock(filename, sentence_num, sentences[sentence_num]);
    if (!lock_id) {
        free_string_array(sentences, num_sentences);
        snprintf(buffer, sizeof(buffer), "%s Sentence is locked or no lock slots available\n", MSG_ERROR);
        send(sock, buffer, strlen(buffer), 0);
        return;
    }
    
    printf("SS: Write lock acquired for sentence %d (lock ID: %d)\n", sentence_num, lock_id);
    
    // Send ACK
    snprintf(buffer, sizeof(buffer), "%s\n", MSG_ACK);
    send(sock, buffer, strlen(buffer), 0);
    
    // Receive modifications until ETIRW
    int done = 0;
    while (!done) {
        memset(buffer, 0, sizeof(buffer));
        int n = recv(sock, buffer, sizeof(buffer) - 1, 0);
        if (n <= 0) break;
        
        buffer[n] = '\0';
        strip_newline(buffer);
        
        if (strcmp(buffer, "ETIRW") == 0) {
            printf("SS: ETIRW received.\n");
            done = 1;
            break;
        }
        
        // Re-read file to get current state (other users may have modified it)
        free_string_array(sentences, num_sentences);
        fp = fopen(filename, "r");
        if (fp) {
            memset(content, 0, sizeof(content));
            bytes_read = fread(content, 1, sizeof(content) - 1, fp);
            content[bytes_read] = '\0';
            fclose(fp);
            sentences = split_into_sentences(content, &num_sentences);
        }
        
        // Find current position of our locked sentence
        int current_sent_pos = find_locked_sentence_position(lock_id, sentences, num_sentences);
        if (current_sent_pos < 0 || current_sent_pos >= num_sentences) {
            // Sentence was deleted or can't be found, use original position as fallback
            current_sent_pos = sentence_num;
            if (current_sent_pos >= num_sentences) {
                // Extend sentences array if needed
                num_sentences = current_sent_pos + 1;
                sentences = realloc(sentences, sizeof(char*) * num_sentences);
                for (int i = current_sent_pos; i < num_sentences; i++) {
                    sentences[i] = strdup("");
                }
            }
        }
        
        sentence_num = current_sent_pos; // Update to current position
        
        // Parse: <word_position> <new_words>
        char *space_pos = strchr(buffer, ' ');
        if (!space_pos) {
            snprintf(buffer, sizeof(buffer), "%s Invalid format. Use: <position> <words>\n", MSG_ERROR);
            send(sock, buffer, strlen(buffer), 0);
            continue;
        }
        
        *space_pos = '\0';
        
        // Validate that position is a number
        char *endptr;
        long word_pos_long = strtol(buffer, &endptr, 10);
        if (*endptr != '\0' || word_pos_long < 0) {
            snprintf(buffer, sizeof(buffer), "%s Position must be a non-negative number. Format: <position> <words>\n", MSG_ERROR);
            send(sock, buffer, strlen(buffer), 0);
            *space_pos = ' '; // Restore for next iteration
            continue;
        }
        
        int word_pos = (int)word_pos_long;
        char *new_text = space_pos + 1;
        
        printf("SS: Inserting at word %d in sentence %d: '%s'\n", word_pos, sentence_num, new_text);
        
        // Split current sentence into words
        int num_words = 0;
        char** words = split_sentence_into_words(sentences[sentence_num], &num_words);
        
        // Check if original sentence has a delimiter at the end
        char orig_sentence_delim = '\0';
        int orig_sent_len = strlen(sentences[sentence_num]);
        if (orig_sent_len > 0 && is_sentence_delimiter(sentences[sentence_num][orig_sent_len - 1])) {
            orig_sentence_delim = sentences[sentence_num][orig_sent_len - 1];
        }
        
        // Check if new_text contains sentence delimiters
        int has_delimiter = 0;
        char delimiter = '\0';
        for (int i = 0; new_text[i]; i++) {
            if (is_sentence_delimiter(new_text[i])) {
                has_delimiter = 1;
                delimiter = new_text[i];
                break;
            }
        }
        
        if (has_delimiter) {
            printf("SS: Delimiter '%c' detected, splitting sentence\n", delimiter);
            
            // Split new_text at delimiter
            char new_text_copy[BUFFER_SIZE];
            strcpy(new_text_copy, new_text);
            
            char *delim_pos = new_text_copy;
            while (*delim_pos && !is_sentence_delimiter(*delim_pos)) {
                delim_pos++;
            }
            
            char saved_delim = *delim_pos;
            *delim_pos = '\0';
            char *part1 = new_text_copy;  // Words before delimiter
            char *part2 = delim_pos + 1;  // Words after delimiter
            
            // Trim whitespace from part2
            while (*part2 && isspace(*part2)) part2++;
            
            // Parse part1 into words
            int new_word_count = 0;
            char** new_text_words = split_sentence_into_words(part1, &new_word_count);
            
            // Build first sentence: words[0..word_pos-1] + new_text_words + delimiter
            int first_sent_count = word_pos + new_word_count;
            char** first_sent_words = malloc(sizeof(char*) * (first_sent_count > 0 ? first_sent_count : 1));
            
            int idx = 0;
            // Copy original words before insertion point
            for (int i = 0; i < word_pos && i < num_words; i++) {
                first_sent_words[idx++] = strdup(words[i]);
            }
            // Add new words
            for (int i = 0; i < new_word_count; i++) {
                if (i == new_word_count - 1 && idx > 0) {
                    // Last word gets the delimiter
                    char temp_word[BUFFER_SIZE];
                    snprintf(temp_word, sizeof(temp_word), "%s%c", new_text_words[i], saved_delim);
                    first_sent_words[idx++] = strdup(temp_word);
                } else if (i == new_word_count - 1 && idx == 0) {
                    // Only word, gets delimiter
                    char temp_word[BUFFER_SIZE];
                    snprintf(temp_word, sizeof(temp_word), "%s%c", new_text_words[i], saved_delim);
                    first_sent_words[idx++] = strdup(temp_word);
                } else {
                    first_sent_words[idx++] = strdup(new_text_words[i]);
                }
            }
            
            // If no new words, attach delimiter to last word before insertion point
            if (new_word_count == 0 && word_pos > 0 && word_pos <= num_words) {
                idx--; // Back up to last word
                char temp_word[BUFFER_SIZE];
                snprintf(temp_word, sizeof(temp_word), "%s%c", first_sent_words[idx], saved_delim);
                free(first_sent_words[idx]);
                first_sent_words[idx++] = strdup(temp_word);
            }
            
            // Rebuild sentence 0
            free(sentences[sentence_num]);
            if (idx > 0) {
                sentences[sentence_num] = join_words_to_sentence(first_sent_words, idx);
            } else {
                // No words, just delimiter
                char temp[2] = {saved_delim, '\0'};
                sentences[sentence_num] = strdup(temp);
            }
            
            free_string_array(first_sent_words, idx);
            free_string_array(new_text_words, new_word_count);
            
            // Build remaining sentences from part2 + original remaining words
            // First, reconstruct the text after the first delimiter
            char remaining_text[BUFFER_SIZE * 2];
            remaining_text[0] = '\0';
            
            // Add part2 (text after first delimiter)
            if (strlen(part2) > 0) {
                strcat(remaining_text, part2);
            }
            
            // Add remaining original words
            if (word_pos < num_words) {
                if (strlen(remaining_text) > 0) {
                    strcat(remaining_text, " ");
                }
                for (int i = word_pos; i < num_words; i++) {
                    strcat(remaining_text, words[i]);
                    if (i < num_words - 1) {
                        strcat(remaining_text, " ");
                    }
                }
            }
            
            // Add original sentence delimiter if it existed
            if (orig_sentence_delim) {
                int len = strlen(remaining_text);
                remaining_text[len] = orig_sentence_delim;
                remaining_text[len + 1] = '\0';
            }
            
            // Now split remaining_text into sentences (handles multiple delimiters!)
            int new_sentence_count = 0;
            char** new_sentences = split_into_sentences(remaining_text, &new_sentence_count);
            
            if (new_sentence_count > 0) {
                // Make space for new sentences
                num_sentences += new_sentence_count;
                sentences = realloc(sentences, sizeof(char*) * num_sentences);
                
                // Shift existing sentences down
                for (int i = num_sentences - 1; i > sentence_num + new_sentence_count; i--) {
                    sentences[i] = sentences[i - new_sentence_count];
                }
                
                // Insert new sentences
                for (int i = 0; i < new_sentence_count; i++) {
                    sentences[sentence_num + 1 + i] = strdup(new_sentences[i]);
                }
                
                // Free temporary array
                free_string_array(new_sentences, new_sentence_count);
            }
        } else {
            // No delimiter - simple word insertion
            int new_word_count = 0;
            char** new_text_words = split_sentence_into_words(new_text, &new_word_count);
            
            int final_word_count = num_words + new_word_count;
            char** final_words = malloc(sizeof(char*) * final_word_count);
            
            int idx = 0;
            for (int i = 0; i < word_pos && i < num_words; i++) {
                final_words[idx++] = strdup(words[i]);
            }
            for (int i = 0; i < new_word_count; i++) {
                final_words[idx++] = strdup(new_text_words[i]);
            }
            for (int i = word_pos; i < num_words; i++) {
                final_words[idx++] = strdup(words[i]);
            }
            
            // Check if original sentence had delimiter at end
            char orig_delim = '\0';
            int orig_len = strlen(sentences[sentence_num]);
            if (orig_len > 0 && is_sentence_delimiter(sentences[sentence_num][orig_len - 1])) {
                orig_delim = sentences[sentence_num][orig_len - 1];
            }
            
            free(sentences[sentence_num]);
            sentences[sentence_num] = join_words_to_sentence(final_words, idx);
            
            // Re-add delimiter if it existed
            if (orig_delim) {
                char temp[BUFFER_SIZE];
                snprintf(temp, sizeof(temp), "%s%c", sentences[sentence_num], orig_delim);
                free(sentences[sentence_num]);
                sentences[sentence_num] = strdup(temp);
            }
            
            free_string_array(final_words, idx);
            free_string_array(new_text_words, new_word_count);
        }
        
        free_string_array(words, num_words);
        
        snprintf(buffer, sizeof(buffer), "%s\n", MSG_ACK);
        send(sock, buffer, strlen(buffer), 0);
    }
    
    // Write back to file
    char* final_content = join_sentences(sentences, num_sentences);
    
    fp = fopen(filename, "w");
    if (fp) {
        fprintf(fp, "%s", final_content);
        fclose(fp);
        
        printf("SS: Write complete. Content: '%s'\n", final_content);
        snprintf(msg, sizeof(msg), "WRITE completed successfully: %s (sentence %d, %d total sentences)", 
                 filename, sentence_num, num_sentences);
        log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
        
        snprintf(buffer, sizeof(buffer), "%s\n", MSG_ACK);
        send(sock, buffer, strlen(buffer), 0);
    } else {
        snprintf(msg, sizeof(msg), "WRITE failed - cannot write to file: %s", filename);
        log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, msg);
        
        snprintf(buffer, sizeof(buffer), "%s Cannot write to file\n", MSG_ERROR);
        send(sock, buffer, strlen(buffer), 0);
    }
    
    free(final_content);
    free_string_array(sentences, num_sentences);
    
    // Release sentence lock by ID
    release_sentence_lock_by_id(lock_id);
}

// ========== BONUS: CHECKPOINT IMPLEMENTATIONS ==========

/**
 * @brief [BONUS] Create a checkpoint (snapshot) of a file
 */
void do_checkpoint(int sock, const char *filename, const char *tag) {
    char msg[256];
    snprintf(msg, sizeof(msg), "Creating checkpoint '%s' for file: %s", tag, filename);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    pthread_mutex_lock(&file_system_mutex);
    
    // Create checkpoint filename
    char checkpoint_file[512];
    snprintf(checkpoint_file, sizeof(checkpoint_file), ".checkpoint_%s_%s", filename, tag);
    
    // Copy current file to checkpoint
    FILE *src = fopen(filename, "r");
    if (!src) {
        pthread_mutex_unlock(&file_system_mutex);
        log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, "Source file not found");
        send(sock, MSG_ERROR "File not found\n", strlen(MSG_ERROR "File not found\n"), 0);
        return;
    }
    
    FILE *dest = fopen(checkpoint_file, "w");
    if (!dest) {
        fclose(src);
        pthread_mutex_unlock(&file_system_mutex);
        log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, "Failed to create checkpoint file");
        send(sock, MSG_ERROR "Failed to create checkpoint\n", strlen(MSG_ERROR "Failed to create checkpoint\n"), 0);
        return;
    }
    
    // Copy content
    char buffer[BUFFER_SIZE];
    size_t bytes;
    while ((bytes = fread(buffer, 1, sizeof(buffer), src)) > 0) {
        fwrite(buffer, 1, bytes, dest);
    }
    
    fclose(src);
    fclose(dest);
    pthread_mutex_unlock(&file_system_mutex);
    
    snprintf(msg, sizeof(msg), "Checkpoint created: %s", checkpoint_file);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    send(sock, MSG_ACK, strlen(MSG_ACK), 0);
}

/**
 * @brief [BONUS] View checkpoint content
 */
void do_viewcheckpoint(int sock, const char *filename, const char *tag) {
    char msg[256];
    snprintf(msg, sizeof(msg), "Viewing checkpoint '%s' for file: %s", tag, filename);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    pthread_mutex_lock(&file_system_mutex);
    
    char checkpoint_file[512];
    snprintf(checkpoint_file, sizeof(checkpoint_file), ".checkpoint_%s_%s", filename, tag);
    
    FILE *fp = fopen(checkpoint_file, "r");
    if (!fp) {
        pthread_mutex_unlock(&file_system_mutex);
        log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, "Checkpoint not found");
        send(sock, MSG_ERROR "Checkpoint not found\n", strlen(MSG_ERROR "Checkpoint not found\n"), 0);
        return;
    }
    
    char buffer[BUFFER_SIZE];
    size_t bytes_read = fread(buffer, 1, BUFFER_SIZE - strlen(MSG_DATA_START) - strlen(MSG_DATA_END) - 1, fp);
    fclose(fp);
    pthread_mutex_unlock(&file_system_mutex);
    
    char response[BUFFER_SIZE];
    snprintf(response, sizeof(response), "%s%.*s\n%s", 
             MSG_DATA_START, (int)bytes_read, buffer, MSG_DATA_END);
    send(sock, response, strlen(response), 0);
    
    snprintf(msg, sizeof(msg), "Checkpoint viewed: %s (%zu bytes)", checkpoint_file, bytes_read);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
}

/**
 * @brief [BONUS] Revert file to a checkpoint
 */
void do_revert(int sock, const char *filename, const char *tag) {
    char msg[256];
    snprintf(msg, sizeof(msg), "Reverting file '%s' to checkpoint '%s'", filename, tag);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    pthread_mutex_lock(&file_system_mutex);
    
    char checkpoint_file[512];
    snprintf(checkpoint_file, sizeof(checkpoint_file), ".checkpoint_%s_%s", filename, tag);
    
    // Open checkpoint
    FILE *src = fopen(checkpoint_file, "r");
    if (!src) {
        pthread_mutex_unlock(&file_system_mutex);
        log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, "Checkpoint not found");
        send(sock, MSG_ERROR "Checkpoint not found\n", strlen(MSG_ERROR "Checkpoint not found\n"), 0);
        return;
    }
    
    // Overwrite current file
    FILE *dest = fopen(filename, "w");
    if (!dest) {
        fclose(src);
        pthread_mutex_unlock(&file_system_mutex);
        log_message(ss_log_file, "SS", "ERROR", NULL, NULL, 0, "Failed to open file for writing");
        send(sock, MSG_ERROR "Failed to revert file\n", strlen(MSG_ERROR "Failed to revert file\n"), 0);
        return;
    }
    
    // Copy content
    char buffer[BUFFER_SIZE];
    size_t bytes;
    while ((bytes = fread(buffer, 1, sizeof(buffer), src)) > 0) {
        fwrite(buffer, 1, bytes, dest);
    }
    
    fclose(src);
    fclose(dest);
    pthread_mutex_unlock(&file_system_mutex);
    
    snprintf(msg, sizeof(msg), "File reverted successfully: %s -> %s", filename, checkpoint_file);
    log_message(ss_log_file, "SS", "INFO", NULL, NULL, 0, msg);
    
    send(sock, MSG_ACK, strlen(MSG_ACK), 0);
}
