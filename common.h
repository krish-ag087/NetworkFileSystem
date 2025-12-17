#ifndef COMMON_H
#define COMMON_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <pthread.h> // For threading in SS and Client
#include <errno.h>   // For error checking
#include <time.h>    // For usleep in STREAM
#include <sys/stat.h> // Added for stat struct

// --- System-Wide Definitions ---

// Name Server (Person A)
// Default IP - can be overridden by environment variable NM_IP
#define DEFAULT_NM_IP "127.0.0.1"
#define NM_PORT 8080

// Storage Server (Person B)
// This is the port the SS will open for *Clients*
#define SS_LISTEN_PORT 9001

// Standard buffer size
#define BUFFER_SIZE 4096


// --- Error Codes ---
#define ERR_FILE_NOT_FOUND  "ERROR 404 File not found\n"
#define ERR_ACCESS_DENIED   "ERROR 403 Access denied\n"
#define ERR_FILE_EXISTS     "ERROR 409 File already exists\n"
#define ERR_SERVER_FULL     "ERROR 507 Server full\n"
#define ERR_UNKNOWN_CMD     "ERROR 400 Unknown command\n"
#define ERR_SS_FAILURE      "ERROR 500 Storage Server Failure\n"

// --- Protocol Definitions (All Phases) ---

// Phase 1: Initial Handshake
#define MSG_INIT_SS "INIT_SS"
#define MSG_INIT_CLIENT "INIT_CLIENT"

// Phase 2: NM-Direct Replies
#define MSG_DATA_START "DATA_START\n" // For multi-line data (VIEW, LIST)
#define MSG_DATA_END "DATA_END\n"     // Signals end of multi-line data

// Phase 3: Client-NM-SS Redirect
#define MSG_OK_GOTO "OK_GOTO" // NM replies: "OK_GOTO <ip> <port>\n"
#define MSG_STOP "STOP\n"     // SS replies: Signals end of READ/STREAM

// Phase 3: NM-SS Internal Commands
#define MSG_INTERNAL_FETCH "INTERNAL_FETCH" // NM to SS: "INTERNAL_FETCH <file>"
#define MSG_INTERNAL_CREATE "CREATE"        // NM to SS: "CREATE <file>"
#define MSG_INTERNAL_DELETE "DELETE"        // NM to SS: "DELETE <file>"
#define MSG_INTERNAL_CHECKPOINT "CHECKPOINT" // NM to SS: "CHECKPOINT <file> <tag>"
#define MSG_INTERNAL_REPLICATE "REPLICATE"   // NM to SS: "REPLICATE <file>"

// Bonus: Folder Operations
#define MSG_CREATEFOLDER "CREATEFOLDER"
#define MSG_MOVE "MOVE"
#define MSG_VIEWFOLDER "VIEWFOLDER"

// Bonus: Checkpoint Operations
#define MSG_CHECKPOINT "CHECKPOINT"
#define MSG_VIEWCHECKPOINT "VIEWCHECKPOINT"
#define MSG_REVERT "REVERT"
#define MSG_LISTCHECKPOINTS "LISTCHECKPOINTS"

// Bonus: Access Requests
#define MSG_REQUESTACCESS "REQUESTACCESS"
#define MSG_VIEWREQUESTS "VIEWREQUESTS"
#define MSG_APPROVEREQUEST "APPROVEREQUEST"
#define MSG_DENYREQUEST "DENYREQUEST"

// Universal Replies
#define MSG_ACK "ACK\n"
#define MSG_ERROR "ERROR\n" // Generic error

// --- Utility Functions ---

/*
 * Utility function to print an error message and exit.
 */
static inline void die(const char *message) {
    perror(message);
    exit(EXIT_FAILURE);
}

/*
 * Utility function to strip trailing newline from fgets or recv
 */
static inline void strip_newline(char *str) {
    char *p = strchr(str, '\n');
    if (p) {
        *p = 0;
    }
}

/*
 * Get the local IP address of this machine (for network communication)
 * Falls back to 127.0.0.1 if unable to determine
 */
static inline void get_local_ip(char *ip_buffer, size_t buffer_size) {
    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock < 0) {
        strcpy(ip_buffer, "127.0.0.1");
        return;
    }
    
    // Connect to a public DNS server (doesn't actually send data)
    // This tricks the OS into revealing which network interface would be used
    struct sockaddr_in test_addr;
    memset(&test_addr, 0, sizeof(test_addr));
    test_addr.sin_family = AF_INET;
    test_addr.sin_port = htons(53); // DNS port
    test_addr.sin_addr.s_addr = inet_addr("8.8.8.8"); // Google DNS
    
    if (connect(sock, (struct sockaddr *)&test_addr, sizeof(test_addr)) < 0) {
        close(sock);
        strcpy(ip_buffer, "127.0.0.1");
        return;
    }
    
    // Get the local address that was assigned
    struct sockaddr_in local_addr;
    socklen_t addr_len = sizeof(local_addr);
    if (getsockname(sock, (struct sockaddr *)&local_addr, &addr_len) < 0) {
        close(sock);
        strcpy(ip_buffer, "127.0.0.1");
        return;
    }
    
    close(sock);
    
    // Convert to string
    const char *ip_str = inet_ntoa(local_addr.sin_addr);
    if (ip_str) {
        strncpy(ip_buffer, ip_str, buffer_size - 1);
        ip_buffer[buffer_size - 1] = '\0';
    } else {
        strcpy(ip_buffer, "127.0.0.1");
    }
}

/*
 * Get the Name Server IP from environment variable or use default
 */
static inline void get_nm_ip(char *ip_buffer, size_t buffer_size) {
    const char *env_ip = getenv("NM_IP");
    if (env_ip && strlen(env_ip) > 0) {
        strncpy(ip_buffer, env_ip, buffer_size - 1);
        ip_buffer[buffer_size - 1] = '\0';
    } else {
        strcpy(ip_buffer, DEFAULT_NM_IP);
    }
}

/*
 * Utility function to get current timestamp as string
 */
static inline void get_timestamp(char *buffer, size_t size) {
    time_t now = time(NULL);
    struct tm *tm_info = localtime(&now);
    strftime(buffer, size, "%Y-%m-%d %H:%M:%S", tm_info);
}

/*
 * Comprehensive logging function
 * Format: [TIMESTAMP] [COMPONENT] [LEVEL] [USER@IP:PORT] Message
 * 
 * @param log_file File pointer to write to (can be NULL for stdout only)
 * @param component Component name (e.g., "NM", "SS", "CLIENT")
 * @param level Log level (e.g., "INFO", "ERROR", "DEBUG")
 * @param username Username (can be NULL)
 * @param ip IP address (can be NULL)
 * @param port Port number (0 if not applicable)
 * @param message Log message
 */
static inline void log_message(FILE *log_file, const char *component, 
                               const char *level, const char *username, 
                               const char *ip, int port, const char *message) {
    char timestamp[64];
    get_timestamp(timestamp, sizeof(timestamp));
    
    char log_entry[BUFFER_SIZE];
    
    // Build user@ip:port part
    char user_info[256] = "";
    if (username && ip && port > 0) {
        snprintf(user_info, sizeof(user_info), " [%s@%s:%d]", username, ip, port);
    } else if (username) {
        snprintf(user_info, sizeof(user_info), " [%s]", username);
    } else if (ip && port > 0) {
        snprintf(user_info, sizeof(user_info), " [%s:%d]", ip, port);
    }
    
    // Format: [TIMESTAMP] [COMPONENT] [LEVEL] [USER@IP:PORT] Message
    snprintf(log_entry, sizeof(log_entry), "[%s] [%s] [%s]%s %s\n",
             timestamp, component, level, user_info, message);
    
    // Write to file if provided
    if (log_file) {
        fprintf(log_file, "%s", log_entry);
        fflush(log_file);  // Ensure immediate write
    }
    
    // Always print INFO and ERROR to stdout for NM terminal display
    if (strcmp(level, "INFO") == 0 || strcmp(level, "ERROR") == 0) {
        printf("%s", log_entry);
    }
}

#endif // COMMON_H