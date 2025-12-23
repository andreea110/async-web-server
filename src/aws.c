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

int connection_send_data(struct connection *conn);

static int aws_on_path_cb(http_parser *p, const char *buf, size_t len)
{
	struct connection *conn = (struct connection *)p->data;

	memcpy(conn->request_path, buf, len);
	conn->request_path[len] = '\0';
	conn->have_path = 1;

	return 0;
}

static void connection_prepare_send_reply_header(struct connection *conn)
{
	/* TODO: Prepare the connection buffer to send the reply header. */
	char buff[BUFSIZ];
	sprintf(buff, "HTTP/1.1 200 OK\r\n"
	"Content-Length: %ld\r\n"
	"Connection: close\r\n"
	"\r\n",
	conn->file_size);

	int len = strlen(buff);
	memcpy(conn->send_buffer, buff, len);
	conn->send_pos = 0;
	conn->send_len = len;
}

static void connection_prepare_send_404(struct connection *conn)
{
	/* TODO: Prepare the connection buffer to send the 404 header. */
	char buff[BUFSIZ];
	sprintf(buff, "HTTP/1.1 404 Not Found\r\n"
	"Content-Length: 0\r\n"
	"Connection: close\r\n"
	"\r\n");

	int len = strlen(buff);
	memcpy(conn->send_buffer, buff, len);
	conn->send_pos = 0;
	conn->send_len = len;

}

static enum resource_type connection_get_resource_type(struct connection *conn)
{
	/* TODO: Get resource type depending on request path/filename. Filename should
	 * point to the static or dynamic folder.
	 */
	if(conn->have_path == 0){
		return RESOURCE_TYPE_NONE;
	}

	if(strncmp(conn->request_path, "/static/", 8) == 0){
		memcpy(conn->filename, AWS_DOCUMENT_ROOT, strlen(AWS_DOCUMENT_ROOT));
		int len = strlen(conn->request_path) - 1;
		memcpy(conn->filename + strlen(AWS_DOCUMENT_ROOT),
			conn->request_path + 1, len);
		conn->filename[strlen(AWS_DOCUMENT_ROOT) + len] = '\0';

		return RESOURCE_TYPE_STATIC;
	} else if (strncmp(conn->request_path, "/dynamic/", 9) == 0){
		memcpy(conn->filename, AWS_DOCUMENT_ROOT, strlen(AWS_DOCUMENT_ROOT));
		int len = strlen(conn->request_path) - 1;
		memcpy(conn->filename + strlen(AWS_DOCUMENT_ROOT),
			conn->request_path + 1, len);
		conn->filename[strlen(AWS_DOCUMENT_ROOT) + len] = '\0';

		return RESOURCE_TYPE_DYNAMIC;
	}

	return RESOURCE_TYPE_NONE;
}


struct connection *connection_create(int sockfd)
{
	/* TODO: Initialize connection structure on given socket. */
	struct connection *conn = calloc(1, sizeof(struct connection));
	conn->sockfd = sockfd;
	conn->fd = -1;
	conn->state = STATE_INITIAL;
	return conn;
}

void connection_start_async_io(struct connection *conn)
{
	/* TODO: Start asynchronous operation (read from file).
	 * Use io_submit(2) & friends for reading data asynchronously.
	 */
	int evfd = eventfd(0, EFD_NONBLOCK);
	conn->eventfd = evfd;
	size_t to_read = conn->file_size - conn->file_pos;
	if(to_read > BUFSIZ)
		to_read = BUFSIZ;
	io_prep_pread(&conn->iocb, conn->fd, conn->send_buffer, to_read, conn->file_pos);
	io_set_eventfd(&conn->iocb, conn->eventfd);
	conn->piocb[0] = &conn->iocb;
	io_submit(ctx, 1, conn->piocb);
	w_epoll_add_ptr_in(epollfd, conn->eventfd, conn);

	conn->state = STATE_ASYNC_ONGOING;
}

void connection_remove(struct connection *conn)
{
	/* TODO: Remove connection handler. */
	close(conn->sockfd);
	if(conn->fd >= 0)
		close(conn->fd);
	free(conn);
}

void handle_new_connection(void)
{
	/* TODO: Handle a new connection request on the server socket. */
	int connectfd;
	struct connection *conn;

	/* TODO: Accept new connection. */
	connectfd = accept(listenfd, NULL, NULL);
	if(connectfd < 0) {
		if(errno == EAGAIN || errno == EWOULDBLOCK) {
			return;
		}
		return;
	}

	/* TODO: Set socket to be non-blocking. */
	int old_flags = fcntl(connectfd, F_GETFL, 0);
	int new_flags = old_flags | O_NONBLOCK;
	fcntl(connectfd, F_SETFL, new_flags);

	/* TODO: Instantiate new connection handler. */
	conn = connection_create(connectfd);

	/* TODO: Add socket to epoll. */
	w_epoll_add_ptr_in(epollfd, connectfd, conn);

	/* TODO: Initialize HTTP_REQUEST parser. */
	http_parser_init(&conn->request_parser, HTTP_REQUEST);
	conn->request_parser.data = conn;
}

void receive_data(struct connection *conn)
{
	/* TODO: Receive message on socket.
	 * Store message in recv_buffer in struct connection.
	 */
	char *addr = conn->recv_buffer + conn->recv_len;

	int len = BUFSIZ - conn->recv_len;

	int rc = recv(conn->sockfd, addr, len, 0);

	if(rc == 0){
		conn->state = STATE_CONNECTION_CLOSED;
		return;
	}

	if(rc < 0){
		if(errno == EAGAIN || errno == EWOULDBLOCK){
			return;
		}
		conn->state = STATE_CONNECTION_CLOSED;
		return;
	}

	if(rc > 0){
		conn->state = STATE_RECEIVING_DATA;
		conn->recv_len += rc;
	}

	// check if was received full http request
	if(conn->recv_len >= 4)
		if(strstr(conn->recv_buffer, "\r\n\r\n") != NULL){
			conn->state = STATE_REQUEST_RECEIVED;
		}

}

int connection_open_file(struct connection *conn)
{
	/* TODO: Open file and update connection fields. */
	int fd = open(conn->filename, O_RDONLY);
	if(fd >= 0){
		conn->file_pos = 0;
		conn->fd = fd;
		struct stat info;
		fstat(fd, &info);
		conn->file_size = info.st_size;
		return 0;
	}
	return -1;
}

void connection_complete_async_io(struct connection *conn)
{
	/* TODO: Complete asynchronous operation; operation returns successfully.
	 * Prepare socket for sending.
	 */
	struct io_event events;
	int n = io_getevents(ctx, 1, 1, &events, NULL);

	if(n > 0) {
	int read_bytes = events.res;
	conn->async_read_len = read_bytes;
	conn->send_pos = 0;
	conn->send_len = read_bytes;
	w_epoll_remove_ptr(epollfd, conn->eventfd, conn);
	close(conn->eventfd);
	conn->state = STATE_SENDING_DATA;
	w_epoll_add_ptr_out(epollfd, conn->sockfd, conn);
	}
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

	http_parser *parser = &conn->request_parser;
	size_t ret = http_parser_execute(parser,
		&settings_on_path,
		conn->recv_buffer,
		conn->recv_len);

	if(ret != conn->recv_len){
		return -1;
	}

	return 0;
}

enum connection_state connection_send_static(struct connection *conn)
{
	/* TODO: Send static data using sendfile(2). */
	if(conn->send_pos < conn->send_len){
		int ret = connection_send_data(conn);
		if(ret < 0){
			return STATE_CONNECTION_CLOSED;
		}
		if(conn->send_pos < conn->send_len){
			return STATE_SENDING_HEADER;
		}
	}
	ssize_t ret = sendfile(conn->sockfd, conn->fd, 
		(off_t *)&conn->file_pos, conn->file_size - conn->file_pos);

	if(ret < 0){
		if(errno == EAGAIN || errno == EWOULDBLOCK){
			return STATE_SENDING_DATA;
		}
		return STATE_CONNECTION_CLOSED;
	}

	if(ret >= 0){
		if(conn->file_pos >= conn->file_size){
			return STATE_DATA_SENT;
		}
		return STATE_SENDING_DATA;
	}
	return STATE_CONNECTION_CLOSED;
}

int connection_send_data(struct connection *conn)
{
	/* May be used as a helper function. */
	/* TODO: Send as much data as possible from the connection send buffer.
	 * Returns the number of bytes sent or -1 if an error occurred
	 */
	if(conn->send_pos == conn->send_len)
		return 0;
	int ret = send(conn->sockfd, conn->send_buffer + conn->send_pos, conn->send_len - conn->send_pos, 0);

	if(ret > 0){
		conn->send_pos += ret;
		return ret;
	}
	if(ret == 0)
		return -1;
	if(ret < 0) {
		if(errno == EAGAIN || errno == EWOULDBLOCK) {
			return 0;
		} 
	}
	return -1;
}


int connection_send_dynamic(struct connection *conn)
{
	/* TODO: Read data asynchronously.
	 * Returns 0 on success and -1 on error.
	 */


	if(conn->state == STATE_SENDING_HEADER) {
		int ret = connection_send_data(conn);
		if(ret < 0){
			return -1;
		}
		if(conn->send_pos < conn->send_len){
			return 0;
		}

		connection_start_async_io(conn);
		return 0;
	}

	// send data
	if(conn->async_read_len > 0){
		int ret = connection_send_data(conn);
		if(ret < 0){
			return -1;
		}
		if(conn->send_pos < conn->send_len){
			conn->state = STATE_SENDING_DATA;
			return 0;
		}

		// update file position
		conn->file_pos += conn->async_read_len;
		conn->send_len = 0;
		conn->send_pos = 0;
		conn->async_read_len = 0;

		if(conn->file_pos < conn->file_size){
			connection_start_async_io(conn);
			return 0;
		}
		

		conn->state = STATE_DATA_SENT;
		return 0;
	}

	return 0;
}


void handle_input(struct connection *conn)
{
	/* TODO: Handle input information: may be a new message or notification of
	 * completion of an asynchronous I/O operation.
	 */

	switch (conn->state) {
	
		case STATE_INITIAL:
		case STATE_RECEIVING_DATA:

		receive_data(conn);

		if(conn->state != STATE_REQUEST_RECEIVED) {
			break;
		}

		int ret = parse_header(conn);
		if(ret < 0) {
			connection_prepare_send_404(conn);
			conn->state = STATE_SENDING_404;
			w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
			break;
		}
		
		conn->res_type = connection_get_resource_type(conn);
		if(conn->res_type == RESOURCE_TYPE_NONE) {
			connection_prepare_send_404(conn);
			conn->state = STATE_SENDING_404;
			w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
			break;
		}

		
		
		if(conn->res_type == RESOURCE_TYPE_STATIC) {
			if(connection_open_file(conn) == 0) {
				connection_prepare_send_reply_header(conn);
				conn->state = STATE_SENDING_HEADER;
				w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
				break;
			} else {
				connection_prepare_send_404(conn);
				conn->state = STATE_SENDING_404;
				w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
				break;
			}
		}

		if(conn->res_type == RESOURCE_TYPE_DYNAMIC) {
			if(connection_open_file(conn) == 0) {
				connection_prepare_send_reply_header(conn);
				conn->state = STATE_SENDING_HEADER;
				w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
				
				break;
			} else {
				connection_prepare_send_404(conn);
				conn->state = STATE_SENDING_404;
				w_epoll_update_ptr_out(epollfd, conn->sockfd, conn);
				break;
			}
		}
		break;
	
	case STATE_ASYNC_ONGOING:
		connection_complete_async_io(conn);
		break;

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
		case STATE_SENDING_HEADER:
		case STATE_SENDING_DATA:
			if(conn->res_type == RESOURCE_TYPE_STATIC)
				conn->state = connection_send_static(conn);
			else if(conn->res_type == RESOURCE_TYPE_DYNAMIC)
				connection_send_dynamic(conn);
			break;

		case STATE_SENDING_404:
			connection_send_data(conn);
			if(conn->send_pos == conn->send_len) {
				conn->state = STATE_404_SENT;
			}
			break;

		case STATE_ASYNC_ONGOING:
			break;

		case STATE_DATA_SENT:
		case STATE_404_SENT:
			conn->state = STATE_CONNECTION_CLOSED;
			break;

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
	if(event & EPOLLIN) {
		handle_input(conn);
	}
	if(event & EPOLLOUT) {
		handle_output(conn);
	}
	
	if(conn->state == STATE_CONNECTION_CLOSED) {
		w_epoll_remove_ptr(epollfd, conn->sockfd, conn);
		connection_remove(conn);
	}
}

int main(void)
{
	int rc;

	/* TODO: Initialize asynchronous operations. */
	io_setup(256, &ctx);

	/* TODO: Initialize multiplexing. */
	epollfd = w_epoll_create();
	DIE(epollfd < 0, "epoll_create");

	/* TODO: Create server socket. */
	listenfd = tcp_create_listener(AWS_LISTEN_PORT, DEFAULT_LISTEN_BACKLOG);

	/* TODO: Add server socket to epoll object*/
	rc = w_epoll_add_ptr_in(epollfd, listenfd, NULL);
	DIE(rc < 0, "epoll_ctl");

	/* Uncomment the following line for debugging. */
	dlog(LOG_INFO, "Server waiting for connections on port %d\n", AWS_LISTEN_PORT);

	/* server main loop */
	while (1) {
		struct epoll_event rev;

		/* TODO: Wait for events. */
		w_epoll_wait_infinite(epollfd, &rev);

		/* TODO: Switch event types; consider
		 *   - new connection requests (on server socket)
		 *   - socket communication (on connection sockets)
		 */
		if(rev.data.ptr == NULL){
			handle_new_connection();
		} else {
			handle_client(rev.events, (struct connection *)rev.data.ptr);
		}
		

	}

	return 0;
}
