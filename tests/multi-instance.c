/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */

#include <stdio.h>
#include <assert.h>
#include <unistd.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>

#include <abt.h>
#include <abt-io.h>

/* instances with and without io_uring must be able to coexist in a process */

static abt_io_instance_id init_instance(const char* config)
{
    struct abt_io_init_info args = {0};
    abt_io_instance_id      aid;

    args.json_config = config;
    aid              = abt_io_init_ext(&args);
    assert(aid != NULL);
    return aid;
}

/* write and read back using both the blocking and non-blocking functions */
static void check_io(abt_io_instance_id aid, int fd)
{
    const char   msg[] = "hello";
    char         buf[sizeof(msg)];
    ssize_t      ret;
    abt_io_op_t* op;

    ret = abt_io_pwrite(aid, fd, msg, sizeof(msg), 0);
    assert(ret == sizeof(msg));

    memset(buf, 0, sizeof(buf));
    ret = abt_io_pread(aid, fd, buf, sizeof(buf), 0);
    assert(ret == sizeof(buf));
    assert(memcmp(buf, msg, sizeof(msg)) == 0);

    op = abt_io_pwrite_nb(aid, fd, msg, sizeof(msg), 0, &ret);
    assert(op != NULL);
    abt_io_op_wait(op);
    abt_io_op_free(op);
    assert(ret == sizeof(msg));

    memset(buf, 0, sizeof(buf));
    op = abt_io_pread_nb(aid, fd, buf, sizeof(buf), 0, &ret);
    assert(op != NULL);
    abt_io_op_wait(op);
    abt_io_op_free(op);
    assert(ret == sizeof(buf));
    assert(memcmp(buf, msg, sizeof(msg)) == 0);
}

int main(int argc, char** argv)
{
    abt_io_instance_id aid;
    abt_io_instance_id uring_aid;
    char template[] = "/tmp/XXXXXX";
    int fd;
    int ret;

    ABT_init(argc, argv);

    aid = init_instance("{\"num_urings\": 0}");

    fd = abt_io_mkostemp(aid, template, 0);
    assert(fd >= 0);

    check_io(aid, fd);

    /* starting an instance with urings must not affect the other one */
    uring_aid = init_instance("{\"num_urings\": 1}");
    check_io(uring_aid, fd);
    check_io(aid, fd);

    /* nor any instance started after it is gone */
    abt_io_finalize(uring_aid);
    check_io(aid, fd);
    abt_io_finalize(aid);
    aid = init_instance("{\"num_urings\": 0}");
    check_io(aid, fd);

    ret = abt_io_close(aid, fd);
    assert(ret == 0);
    ret = abt_io_unlink(aid, template);
    assert(ret == 0);

    abt_io_finalize(aid);
    ABT_finalize();

    return (0);
}
