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
	
	return 0;
}

static int aws_on_headers_complete_cb(http_parser *p)
{
	struct connection *conn = (struct connection *)p->data;

	conn->have_path = 1;
	return 0;
}

static void connection_prepare_send_reply_header(struct connection *conn)
{
	conn->send_len = sprintf(conn->send_buffer,
		"HTTP/1.1 200 OK\r\n"
		"Content-Length: %ld\r\n"
		"Connection: close\r\n"
		"\r\n", conn->file_size);
	conn->send_pos = 0;
}

static void connection_prepare_send_404(struct connection *conn)
{
	conn->send_len = sprintf(conn->send_buffer,
		"HTTP/1.1 404 Not Found\r\n"
		"Content-Length: 0\r\n"
		"Connection: close\r\n"
		"\r\n");
	conn->send_pos = 0;
}

static enum resource_type connection_get_resource_type(struct connection *conn)
{
	if (strstr(conn->request_path, "static/"))
		return RESOURCE_TYPE_STATIC;
	if (strstr(conn->request_path, "dynamic/"))
		return RESOURCE_TYPE_DYNAMIC;
	return RESOURCE_TYPE_NONE;
}


struct connection *connection_create(int sockfd)
{
	struct connection *conn = calloc(1, sizeof(*conn));
	
	DIE(!conn, "calloc");
	conn->sockfd = sockfd;
	conn->fd = -1;
	conn->eventfd = eventfd(0, EFD_NONBLOCK);
	DIE(conn->eventfd < 0, "eventfd");

	http_parser_init(&conn->request_parser, HTTP_REQUEST);
	conn->request_parser.data = conn;
	
	return conn;
}

void connection_start_async_io(struct connection *conn)
{
	size_t to_read = (conn->file_size - conn->file_pos > BUFSIZ) ? BUFSIZ : (conn->file_size - conn->file_pos);

	memset(&conn->iocb, 0, sizeof(struct iocb));
	io_prep_pread(&conn->iocb, conn->fd, conn->send_buffer, to_read, conn->file_pos);
	io_set_eventfd(&conn->iocb, conn->eventfd);
	conn->iocb.data = conn;

	conn->state = STATE_ASYNC_ONGOING;
	struct iocb *piocb[1] = { &conn->iocb };

	w_epoll_add_ptr_in(epollfd, conn->eventfd, conn);
	if (io_submit(ctx, 1, piocb) < 0)
		connection_remove(conn);
}

void connection_remove(struct connection *conn)
{
	if (conn->sockfd >= 0) {
		w_epoll_remove_ptr(epollfd, conn->sockfd, conn);
		close(conn->sockfd);
	}
	if (conn->fd >= 0)
		close(conn->fd);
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
	conn->state = STATE_RECEIVING_DATA;
	w_epoll_add_ptr_in(epollfd, client_sockfd, conn);
}

void receive_data(struct connection *conn)
{
	char buf[BUFSIZ];
	ssize_t bytes = recv(conn->sockfd, buf, BUFSIZ, 0);

	if (bytes <= 0) {
		if (!(bytes < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)))
			connection_remove(conn);
		return;
	}

	http_parser_settings settings = {
		.on_path = aws_on_path_cb,
		.on_headers_complete = aws_on_headers_complete_cb
	};

	http_parser_execute(&conn->request_parser, &settings, buf, bytes);

	if (conn->have_path) {
		if (parse_header(conn))
			w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
	}
}

int connection_open_file(struct connection *conn)
{
	char actual_path[BUFSIZ];
	const char *rel_path = (conn->request_path[0] == '/') ? conn->request_path + 1 : conn->request_path;
	
	snprintf(actual_path, sizeof(actual_path), "%s%s", AWS_DOCUMENT_ROOT, rel_path);
	conn->fd = open(actual_path, O_RDONLY);
	if (conn->fd < 0)
		return -1;

	struct stat st;
	fstat(conn->fd, &st);
	conn->file_size = st.st_size;
	return 0;

}

void connection_complete_async_io(struct connection *conn)
{
	struct io_event io_ev;
	struct timespec ts = {0, 0};

	if (io_getevents(ctx, 1, 1, &io_ev, &ts) > 0) {
		conn->send_len = io_ev.res;
		conn->file_pos += conn->send_len;
		conn->send_pos = 0;
		conn->state = STATE_DATA_SENT;
	}
}

int parse_header(struct connection *conn)
{
	conn->res_type = connection_get_resource_type(conn);
	if (conn->res_type == RESOURCE_TYPE_NONE || connection_open_file(conn) < 0) {
		conn->state = STATE_SENDING_404;
		connection_prepare_send_404(conn);
	} else {
		conn->state = STATE_SENDING_HEADER;
		connection_prepare_send_reply_header(conn);
	}
	return 1;

}

enum connection_state connection_send_static(struct connection *conn)
{
	while (conn->file_pos < conn->file_size) {
		ssize_t bytes = sendfile(conn->sockfd, conn->fd, (off_t *)&conn->file_pos, conn->file_size - conn->file_pos);

		if (bytes < 0) {
			if (errno == EAGAIN || errno == EWOULDBLOCK)
				return STATE_SENDING_DATA;
			return STATE_CONNECTION_CLOSED;
		}
		if (bytes == 0)
			break;
	}
	return (conn->file_pos >= conn->file_size) ? STATE_DATA_SENT : STATE_SENDING_DATA;
}

int connection_send_data(struct connection *conn)
{
	ssize_t bytes = send(conn->sockfd, conn->send_buffer + conn->send_pos, conn->send_len - conn->send_pos, 0);

	if (bytes < 0)
		return (errno == EAGAIN || errno == EWOULDBLOCK) ? 0 : -1;

	conn->send_pos += bytes;
	return bytes;
}


int connection_send_dynamic(struct connection *conn)
{
	connection_start_async_io(conn);
	return 0;
}


void handle_input(struct connection *conn)
{
	switch (conn->state) {
	case STATE_INITIAL:
	case STATE_RECEIVING_DATA:
		receive_data(conn);
		break;

	case STATE_ASYNC_ONGOING:
		{
			uint64_t val;
			if (read(conn->eventfd, &val, sizeof(val)) > 0) {
				connection_complete_async_io(conn);
				w_epoll_remove_ptr(epollfd, conn->eventfd, conn);
				handle_output(conn);
			}
		}
		break;

	default:
		break;
	}
}

void handle_output(struct connection *conn)
{
	while (1) {
		switch (conn->state) {
		case STATE_SENDING_HEADER:
		case STATE_SENDING_404:
			if (connection_send_data(conn) < 0)
				return;
			if (conn->send_pos < conn->send_len)
				return;
			if (conn->state == STATE_SENDING_404) {
				connection_remove(conn);
				return;
			}
			conn->state = STATE_SENDING_DATA;
			conn->send_pos = 0;
			continue;
		case STATE_SENDING_DATA:
			if (conn->res_type == RESOURCE_TYPE_STATIC) {
				if (connection_send_static(conn) == STATE_DATA_SENT) {
					connection_remove(conn);
					return;
				}
				return;
			} else {
				connection_send_dynamic(conn);
				return;
			}

		case STATE_DATA_SENT:
			if (connection_send_data(conn) < 0) return;
			if (conn->send_pos < conn->send_len) return;

			if (conn->file_pos < conn->file_size) {
				conn->state = STATE_SENDING_DATA;
				continue;
			} else {
				connection_remove(conn);
				return;
			}

		default:
			return;
		}
	}
}
void handle_client(uint32_t event, struct connection *conn)
{
	if (event & EPOLLIN) {
		// daca primim date, chemam functia de citire
		handle_input(conn);
	}
	if (event & EPOLLOUT) {
		// daca socket-ul e gata sa primeasca date
		handle_output(conn);
	}
}

int main(void)
{
	int rc;

	// initializare AIO
	rc = io_setup(128, &ctx);
	DIE(rc < 0, "io_setup");
	// initializare epoll
	epollfd = w_epoll_create();
	DIE(epollfd < 0, "w_epoll_create");
	// creare socket server
	listenfd = tcp_create_listener(AWS_LISTEN_PORT, DEFAULT_LISTEN_BACKLOG);
	DIE(listenfd < 0, "tcp_create_listener");
	// adaugare server in multiplexor
	w_epoll_add_fd_in(epollfd, listenfd);

	while (1) {
		struct epoll_event rev;

		rc = epoll_wait(epollfd, &rev, 1, -1);
		DIE(rc < 0, "epoll_wait");

		if (rev.data.fd == listenfd) {
			if (rev.events & EPOLLIN)
				handle_new_connection();
		} else {
			handle_client(rev.events, (struct connection *)rev.data.ptr);
		}
	}

	io_destroy(ctx);
	return 0;
}
