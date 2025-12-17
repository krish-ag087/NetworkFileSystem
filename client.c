#include "common.h"

// Function prototypes
void command_loop(int nm_sock);
void handle_ss_redirect(char *reply, const char *command);
void handle_write_command(int ss_sock, const char *command);
void loop_recv_until_stop(int ss_sock);
void print_data_block(const char *initial_data);

int main() {
    int nm_sock;
    struct sockaddr_in nm_addr;
    char username[128];
    char buffer[BUFFER_SIZE];
    
    // Get Name Server IP (from environment or use default)
    char nm_ip[32];
    get_nm_ip(nm_ip, sizeof(nm_ip));
    
    printf("===========================================\n");
    printf("  Network File System - Client\n");
    printf("===========================================\n");
    printf("Name Server: %s:%d\n", nm_ip, NM_PORT);
    printf("-------------------------------------------\n");

    // --- 1. Get Username ---
    printf("Enter username: ");
    if (fgets(username, sizeof(username), stdin) == NULL) {
        die("fgets() failed");
    }
    strip_newline(username);

    // --- 2. Create Socket and Connect to Name Server ---
    printf("Connecting to Name Server at %s:%d...\n", nm_ip, NM_PORT);
    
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
        fprintf(stderr, "ERROR: Cannot connect to Name Server at %s:%d\n", nm_ip, NM_PORT);
        fprintf(stderr, "Make sure the Name Server is running and accessible.\n");
        die("connect() to Name Server failed");
    }
    printf("✓ Connected to Name Server at %s:%d\n", nm_ip, NM_PORT);

    // --- 3. Send INIT_CLIENT Message (Phase 1) ---
    snprintf(buffer, BUFFER_SIZE, "%s %s\n", MSG_INIT_CLIENT, username);
    if (send(nm_sock, buffer, strlen(buffer), 0) < 0) {
        die("send() failed");
    }

    memset(buffer, 0, BUFFER_SIZE);
    if (recv(nm_sock, buffer, BUFFER_SIZE - 1, 0) <= 0) {
        die("recv() failed or connection closed by NS");
    }

    if (strncmp(buffer, MSG_ACK, strlen(MSG_ACK)) != 0) {
        printf("Client: Registration failed: %s\n", buffer);
        close(nm_sock);
        return 1;
    }
    printf("Client: Registration successful!\n");

    // --- 4. Enter Main Command Loop (Phase 2 & 3) ---
    command_loop(nm_sock);

    // --- 5. Cleanup ---
    close(nm_sock);
    return 0;
}

/**
 * @brief Main command loop for interacting with the Name Server.
 */
void command_loop(int nm_sock) {
    char command_buffer[BUFFER_SIZE];
    char reply_buffer[BUFFER_SIZE];

    while (1) {
        printf("> ");
        if (fgets(command_buffer, BUFFER_SIZE, stdin) == NULL) {
            printf("Exiting...\n");
            break; // Exit on EOF (Ctrl+D)
        }
        
        if (strlen(command_buffer) <= 1) continue; // Skip empty input

        // Send the raw command to the Name Server
        if (send(nm_sock, command_buffer, strlen(command_buffer), 0) < 0) {
            perror("send() to NM failed");
            break;
        }

        // Receive the Name Server's reply
        memset(reply_buffer, 0, BUFFER_SIZE);
        ssize_t bytes_received = recv(nm_sock, reply_buffer, BUFFER_SIZE - 1, 0);
        if (bytes_received <= 0) {
            printf("Connection to Name Server lost.\n");
            break;
        }
        reply_buffer[bytes_received] = '\0';
        
        // Debug: Show what we received
        // printf("Client: Received %zd bytes: [%s]\n", bytes_received, reply_buffer);

        // --- Parse the Name Server's Reply ---

        // Phase 3: Redirect to Storage Server
        if (strncmp(reply_buffer, MSG_OK_GOTO, strlen(MSG_OK_GOTO)) == 0) {
            printf("Client: Received OK_GOTO. Redirecting to SS...\n");
            handle_ss_redirect(reply_buffer, command_buffer);
        }
        // Phase 2: Multi-line data (VIEW, LIST, INFO, EXEC)
        else if (strncmp(reply_buffer, MSG_DATA_START, strlen(MSG_DATA_START)) == 0) {
            // For DATA_START, we need to receive ALL data until DATA_END
            char full_data[BUFFER_SIZE * 4];
            strcpy(full_data, reply_buffer);
            size_t total_received = bytes_received;
            
            // Keep receiving until we find DATA_END
            while (strstr(full_data, MSG_DATA_END) == NULL && total_received < sizeof(full_data) - 1) {
                memset(reply_buffer, 0, BUFFER_SIZE);
                bytes_received = recv(nm_sock, reply_buffer, BUFFER_SIZE - 1, 0);
                if (bytes_received <= 0) break;
                
                reply_buffer[bytes_received] = '\0';
                if (total_received + bytes_received < sizeof(full_data)) {
                    strcat(full_data, reply_buffer);
                    total_received += bytes_received;
                } else {
                    break; // Buffer full
                }
            }
            
            print_data_block(full_data);
        }
        // Phase 1/2: Simple ACK or ERROR
        else {
            printf("%s", reply_buffer); // Print ACK, ERROR, etc. directly
        }
    }
}

/**
 * @brief (Phase 3) Handles connection to the Storage Server after NM redirect.
 */
void handle_ss_redirect(char *reply, const char *command) {
    char ss_ip[16];
    int ss_port;
    int ss_sock;
    struct sockaddr_in ss_addr;

    // Parse "OK_GOTO <ip> <port>\n"
    if (sscanf(reply, "%*s %15s %d", ss_ip, &ss_port) != 2) {
        printf("Client: Failed to parse SS address from NM reply: %s\n", reply);
        return;
    }

    // --- 1. Connect to the specified Storage Server ---
    if ((ss_sock = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        perror("socket() for SS failed");
        return;
    }

    memset(&ss_addr, 0, sizeof(ss_addr));
    ss_addr.sin_family = AF_INET;
    ss_addr.sin_port = htons(ss_port);
    if (inet_pton(AF_INET, ss_ip, &ss_addr.sin_addr) <= 0) {
        perror("inet_pton() for SS failed");
        close(ss_sock);
        return;
    }

    if (connect(ss_sock, (struct sockaddr *)&ss_addr, sizeof(ss_addr)) < 0) {
        perror("connect() to Storage Server failed");
        close(ss_sock);
        return;
    }

    // --- 2. Send the original command to the SS ---
    if (send(ss_sock, command, strlen(command), 0) < 0) {
        perror("send() to SS failed");
        close(ss_sock);
        return;
    }

    // --- 3. Handle SS response based on command ---
    
    // WRITE has a special stateful loop
    if (strncmp(command, "WRITE", 5) == 0) {
        handle_write_command(ss_sock, command);
    }
    // READ and STREAM loop until a STOP message
    else if (strncmp(command, "READ", 4) == 0 || strncmp(command, "STREAM", 6) == 0) {
        loop_recv_until_stop(ss_sock);
    }
    // Other commands (UNDO) just expect a simple ACK/ERROR
    else {
        char ss_reply[BUFFER_SIZE];
        memset(ss_reply, 0, BUFFER_SIZE);
        if (recv(ss_sock, ss_reply, BUFFER_SIZE - 1, 0) > 0) {
            printf("%s", ss_reply);
        }
    }

    // --- 4. Close connection to SS ---
    close(ss_sock);
}

/**
 * @brief (Phase 3) Handles the stateful WRITE ... ETIRW loop.
 */
void handle_write_command(int ss_sock, const char *command) {
    char ss_reply[BUFFER_SIZE];
    char write_line[BUFFER_SIZE];

    // 1. Wait for the initial "sentence locked" ACK from SS
    memset(ss_reply, 0, BUFFER_SIZE);
    if (recv(ss_sock, ss_reply, BUFFER_SIZE - 1, 0) <= 0) {
        printf("Client: No response from SS after sending WRITE.\n");
        return;
    }

    if (strncmp(ss_reply, MSG_ACK, strlen(MSG_ACK)) != 0) {
        printf("Client: Failed to lock sentence: %s", ss_reply);
        return;
    }

    printf("Sentence locked. Enter word updates. Type 'ETIRW' to save.\n");

    // 2. Loop, sending word updates to SS
    while (1) {
        printf("(writing)> ");
        if (fgets(write_line, BUFFER_SIZE, stdin) == NULL) {
            break; // EOF
        }

        if (send(ss_sock, write_line, strlen(write_line), 0) < 0) {
            perror("send() to SS during write failed");
            break;
        }

        // Stop looping when user types ETIRW
        if (strncmp(write_line, "ETIRW", 5) == 0) {
            break;
        }
    }

    // 3. Wait for the final "Write Successful" ACK from SS
    memset(ss_reply, 0, BUFFER_SIZE);
    if (recv(ss_sock, ss_reply, BUFFER_SIZE - 1, 0) > 0) {
        printf("%s", ss_reply); // Should be "ACK\n" (or ERROR)
    } else {
        printf("Client: Did not receive final ACK from SS.\n");
    }
}

/**
 * @brief (Phase 3) Loops recv() and prints data until MSG_STOP is found.
 * Handles storage server going down mid-stream.
 */
void loop_recv_until_stop(int ss_sock) {
    char buffer[BUFFER_SIZE];
    int bytes_received;
    char *stop_marker;
    int stream_interrupted = 0;

    while ((bytes_received = recv(ss_sock, buffer, BUFFER_SIZE - 1, 0)) > 0) {
        buffer[bytes_received] = '\0';

        // Check if the STOP message is in this buffer
        stop_marker = strstr(buffer, MSG_STOP);
        if (stop_marker != NULL) {
            // Print the part before the STOP message
            *stop_marker = '\0';
            printf("%s", buffer);
            break; // Stop receiving
        } else {
            // Print the whole buffer
            printf("%s", buffer);
            fflush(stdout); // Ensure immediate display for streaming effect
        }
    }

    if (bytes_received < 0) {
        perror("\nClient: Error receiving from Storage Server");
        stream_interrupted = 1;
    } else if (bytes_received == 0) {
        // Connection closed by server without STOP message
        if (stop_marker == NULL) {
            printf("\n\n*** ERROR: Storage Server disconnected mid-stream ***\n");
            printf("*** The streaming operation was interrupted ***\n");
            stream_interrupted = 1;
        }
    }
    
    if (!stream_interrupted) {
        printf("\n"); // Add a newline after successful streaming
    }
}

/**
 * @brief (Phase 2) Prints multi-line data block from NM.
 * Assumes data is sent as: DATA_START\n...data...\nDATA_END\n
 */
void print_data_block(const char *initial_data) {
    // Print data between START and END
    char *data_start = strstr(initial_data, MSG_DATA_START);
    if (!data_start) {
        printf("%s", initial_data);
        return;
    }
    
    data_start += strlen(MSG_DATA_START);
    
    // Check if the entire block was received in one go
    char *end = strstr(data_start, MSG_DATA_END);
    if (end != NULL) {
        // Print everything between START and END
        size_t data_len = end - data_start;
        if (data_len > 0) {
            printf("%.*s", (int)data_len, data_start);
        } else {
            printf("(No data)\n");
        }
    } else {
        // Print what we have so far (without DATA_START prefix)
        printf("%s", data_start);
        // Note: If DATA_END wasn't in the first packet, it's likely a small response
        // that fit in one packet anyway. For large responses, we'd need to loop recv.
    }
}