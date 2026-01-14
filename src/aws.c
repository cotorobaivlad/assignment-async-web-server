// SPDX-License-Identifier: BSD-3-Clause

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <sys/types.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/sendfile.h>
#include <sys/eventfd.h>
#include <libaio.h>
#include <errno.h>

#include "aws.h"
#include "utils/util.h"
#include "utils/debug.h"
#include "utils/sock_util.h"
#include "utils/w_epoll.h"

/* server socket file descriptor */
static int listenfd;

/* epoll file descriptor */
static int epollfd;

static io_context_t ctx;

static int aws_on_path_cb(http_parser *p, const char *buf, size_t len)
{
	struct connection *conn = (struct connection *)p->data;

	strncat(conn->request_path, buf, len);
	
	conn->have_path = 1;
	return 0;
}

static void connection_prepare_send_reply_header(struct connection *conn)
{
	/* TODO: Prepare the connection buffer to send the reply header. */
}

static void connection_prepare_send_404(struct connection *conn)
{
	/* TODO: Prepare the connection buffer to send the 404 header. */
}

static enum resource_type connection_get_resource_type(struct connection *conn)
{
	/* TODO: Get resource type depending on request path/filename. Filename should
	 * point to the static or dynamic folder.
	 */
	return RESOURCE_TYPE_NONE;
}


struct connection *connection_create(int sockfd)
{
	struct connection *conn = calloc(1, sizeof(*conn));
	DIE(!conn, "calloc");

	conn->sockfd = sockfd;
	conn->fd = -1;
	conn->eventfd = eventfd(0, EFD_NONBLOCK);
	
	return conn;
}

void connection_start_async_io(struct connection *conn)
{
	/* TODO: Start asynchronous operation (read from file).
	 * Use io_submit(2) & friends for reading data asynchronously.
	 */
}

void connection_remove(struct connection *conn)
{
	if (conn->sockfd >= 0) {
		w_epoll_remove_ptr(epollfd, conn->sockfd, conn);
		close(conn->sockfd);
	}
	if (conn->eventfd >= 0) 
		close(conn->eventfd);
	free(conn);
}

void handle_new_connection(void)
{
	int client_sockfd = accept(listenfd, NULL, NULL);

	if (client_sockfd < 0)
		return;

	int flags = fcntl(client_sockfd, F_GETFL, 0);

	fcntl(client_sockfd, F_SETFL, flags | O_NONBLOCK);

	struct connection *conn = connection_create(client_sockfd);
	
	w_epoll_add_ptr_in(epollfd, client_sockfd, conn);
}

void receive_data(struct connection *conn)
{
		ssize_t bytes_recv;
		struct http_parser_settings settings = {0};
		settings.on_path = aws_on_path_cb;
	
		// citim datele de pe socket
		bytes_recv = recv(conn->sockfd, conn->recv_buffer + conn->recv_len,
			BUFSIZ - conn->recv_len, 0);
	
		if (bytes_recv <= 0) {
			if (bytes_recv < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
				return;
			connection_remove(conn);
			return;
		}
	
		// executăm parserul
		size_t old_len = conn->recv_len;
		conn->recv_len += bytes_recv;
		
		http_parser_execute(&conn->request_parser, &settings, conn->recv_buffer + old_len,
			bytes_recv);
	
		if (strstr(conn->recv_buffer, "\r\n\r\n")) {
			conn->state = STATE_REQUEST_RECEIVED;
			
			// incercăm deschiderea fisierului cerut
			if (connection_open_file(conn) < 0) {
				conn->state = STATE_SENDING_404;
				// buffer-ul de trimitere cu mesajul de eroare
				conn->send_len = sprintf(conn->send_buffer, "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
			} else {
				conn->state = STATE_SENDING_HEADER;
				// buffer-ul cu header-ul de succes
				conn->send_len = sprintf(conn->send_buffer, "HTTP/1.1 200 OK\r\nContent-Length: %ld\r\nConnection: close\r\n\r\n", conn->file_size);
			}
			
			conn->send_pos = 0;
			// trecem în modul de scriere pentru a trimite header-ul pregatit
			w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
		}
}

int connection_open_file(struct connection *conn)
{
	/* TODO: Open file and update connection fields. */

	return -1;
}

void connection_complete_async_io(struct connection *conn)
{
	/* TODO: Complete asynchronous operation; operation returns successfully.
	 * Prepare socket for sending.
	 */
}

int parse_header(struct connection *conn)
{
	/* TODO: Parse the HTTP header and extract the file path. */
	/* Use mostly null settings except for on_path callback. */
	http_parser_settings settings_on_path = {
		.on_message_begin = 0,
		.on_header_field = 0,
		.on_header_value = 0,
		.on_path = aws_on_path_cb,
		.on_url = 0,
		.on_fragment = 0,
		.on_query_string = 0,
		.on_body = 0,
		.on_headers_complete = 0,
		.on_message_complete = 0
	};
	return 0;
}

enum connection_state connection_send_static(struct connection *conn)
{
	/* TODO: Send static data using sendfile(2). */
	return STATE_NO_STATE;
}

int connection_send_data(struct connection *conn)
{
	/* May be used as a helper function. */
	/* TODO: Send as much data as possible from the connection send buffer.
	 * Returns the number of bytes sent or -1 if an error occurred
	 */
	return -1;
}


int connection_send_dynamic(struct connection *conn)
{
	/* TODO: Read data asynchronously.
	 * Returns 0 on success and -1 on error.
	 */
	return 0;
}


void handle_input(struct connection *conn)
{
	/* TODO: Handle input information: may be a new message or notification of
	 * completion of an asynchronous I/O operation.
	 */

	switch (conn->state) {
	default:
		printf("shouldn't get here %d\n", conn->state);
	}
}

void handle_output(struct connection *conn)
{
	/* TODO: Handle output information: may be a new valid requests or notification of
	 * completion of an asynchronous I/O operation or invalid requests.
	 */

	switch (conn->state) {
	default:
		ERR("Unexpected state\n");
		exit(1);
	}
}

void handle_client(uint32_t event, struct connection *conn)
{
	/* TODO: Handle new client. There can be input and output connections.
	 * Take care of what happened at the end of a connection.
	 */
}

int main(void)
{
	int rc;

	// creare socket server
	listenfd = tcp_create_listener(AWS_LISTEN_PORT, DEFAULT_LISTEN_BACKLOG);
	DIE(listenfd < 0, "tcp_create_listener");

	// initializare epoll
	epollfd = w_epoll_create();
	DIE(epollfd < 0, "w_epoll_create");

	// initializare AIO
	rc = io_setup(128, &ctx);
	DIE(rc < 0, "io_setup");

	// adaugare server in multiplexor
	rc = w_epoll_add_fd_in(epollfd, listenfd);
	DIE(rc < 0, "w_epoll_add_fd_in");

	while (1) {
		struct epoll_event ev;
		rc = epoll_wait(epollfd, &ev, 1, -1);
		if (rc < 0) {
			if (errno == EINTR)
				continue;
			break;
		}

		if (ev.data.fd == listenfd) {
			handle_new_connection();
		} else {
			handle_client(ev.events, (struct connection *)ev.data.ptr);
		}
	}

	io_destroy(ctx);
	return 0;
}
