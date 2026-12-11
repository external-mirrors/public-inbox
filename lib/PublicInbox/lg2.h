/*
 * Copyright (C) all contributors <meta@public-inbox.org>
 * License: AGPL-3.0+ <https://www.gnu.org/licenses/agpl-3.0.txt>
 *
 * libgit2 for Inline::C
 * Avoiding Git::Raw since it doesn't guarantee a stable API,
 * while libgit2 itself seems reasonably stable.
 */
#ifdef LG2_EXPERIMENTAL // libgit2 v1.9 built w/ -DEXPERIMENTAL_SHA256=ON
#	include <git2-experimental.h>
#	define MY_OID_MAX_HEXSIZE GIT_OID_MAX_HEXSIZE

static int my_odb_new(git_odb **odb) // TODO: support SHA256
{
	git_odb_options opts = GIT_ODB_OPTIONS_INIT;

	return git_odb_new(odb, &opts);
}

// TODO: see if we can remove abbreviation support...
static int my_oid_fromstrn(git_oid *oid, size_t *full_oidlen,
				const char *str, size_t len)
{
	*full_oidlen = GIT_OID_SHA1_HEXSIZE;
	if (len <= GIT_OID_SHA1_HEXSIZE)
		return git_oid_fromstrn(oid, str, len, GIT_OID_SHA1);
	if (len == GIT_OID_SHA256_HEXSIZE) {
		*full_oidlen = GIT_OID_SHA256_HEXSIZE;
		return git_oid_fromstrn(oid, str, len, GIT_OID_SHA256);
	}
	croak("hex OID of unsupported length: %llu (%s)\n",
		(unsigned long long)len, str);
}
#else // !LG2_EXPERIMENTAL
#	include <git2.h>
#	define my_odb_new(odb) git_odb_new(odb)
#	define MY_OID_MAX_HEXSIZE GIT_OID_HEXSZ

static int my_oid_fromstrn(git_oid *oid, size_t *full_oidlen,
				const char *str, size_t len)
{
	*full_oidlen = GIT_OID_HEXSZ;
	return git_oid_fromstrn(oid, str, len);
}
#endif // !LG2_EXPERIMENTAL

#include <sys/uio.h>
#include <errno.h>
#include <poll.h>

static void croak_if_err(int rc, const char *msg)
{
	if (rc != GIT_OK) {
		const git_error *e = giterr_last();

		croak("%d %s (%s)", rc, msg, e ? e->message : "unknown");
	}
}

SV *new()
{
	git_odb *odb;
	SV *ref, *self;
	int rc = my_odb_new(&odb);
	croak_if_err(rc, "git_odb_new");

	ref = newSViv((IV)odb);
	self = newRV_noinc(ref);
	sv_bless(self, gv_stashpv("PublicInbox::Lg2", GV_ADD));
	SvREADONLY_on(ref);

	return self;
}

static git_odb *odb_ptr(SV *self)
{
	return (git_odb *)SvIV(SvRV(self));
}

void DESTROY(SV *self)
{
	git_odb_free(odb_ptr(self));
}

/* needs "$GIT_DIR/objects", not $GIT_DIR */
void add_alternate(SV *self, const char *objects_path)
{
	int rc = git_odb_add_disk_alternate(odb_ptr(self), objects_path);
	croak_if_err(rc, "git_odb_add_disk_alternate");
}

#define CAPA(v) (sizeof(v) / sizeof((v)[0]))

static int writev_data(int fd, const size_t vec_capa, struct iovec *vec)
{
	int err = 0;
	size_t nvec = vec_capa; // CAPA(vec), always 3

	/* same trailer as git-cat-file --batch */
	vec[2].iov_len = 1;
	vec[2].iov_base = "\n";
	if (vec[0].iov_len == 0)
		--nvec;

	do {
		ssize_t w = writev(fd, vec + vec_capa - nvec, nvec);

		if (w > 0) {
			size_t done = 0;
			size_t i;

			for (i = vec_capa - nvec; i < vec_capa; i++) {
				if (w >= vec[i].iov_len) {
					/* fully written vec */
					w -= vec[i].iov_len;
					done++;
				} else { /* partially written vec */
					char *p = vec[i].iov_base;
					vec[i].iov_base = p + w;
					vec[i].iov_len -= w;
					break;
				}
			}
			nvec -= done;
		} else if (w < 0) {
			err = errno;
			switch (err) {
			case EAGAIN: {
				struct pollfd pfd;
				pfd.events = POLLOUT;
				pfd.fd = fd;
				poll(&pfd, 1, -1);
			}
				/* fall-through */
			case EINTR:
				PERL_ASYNC_CHECK();
				err = 0;
			}
		} else { /* w == 0 */
			err = ENOSPC;
		}
	} while (nvec && !err);

	return err;
}

void writev_wait(int fd, SV *hdr, SV *data)
{
	struct iovec vec[3];
	STRLEN len;
	int err;

	if (!SvOK(hdr) || !SvOK(data))
		croak("BUG bad hdr or data");
	vec[0].iov_base = SvPV(hdr, len);
	vec[0].iov_len = len;
	vec[1].iov_base = SvPV(data, len);
	vec[1].iov_len = len;
	err = writev_data(fd, CAPA(vec), vec);
	if (err)
		croak("writev error: %s", strerror(err));
}

/*
 * returns true on success, false on failure
 * this requires an unabbreviated git OID
 */
int cat_oid(SV *self, int fd, SV *oidsv)
{
	/*
	 * adjust when libgit2 gets SHA-256 support, we return the
	 * same header as git-cat-file --batch "$OID $TYPE $SIZE\n"
	 */
	char hdr[MY_OID_MAX_HEXSIZE + sizeof(" commit 18446744073709551615")];
	struct iovec vec[3];
	size_t nvec = CAPA(vec);
	git_oid oid;
	git_odb_object *object = NULL;
	int rc, err = 0;
	STRLEN oidlen;
	size_t full_oidlen;
	char *oidptr = SvPV(oidsv, oidlen);

	rc = my_oid_fromstrn(&oid, &full_oidlen, oidptr, oidlen);
	if (rc == GIT_OK)
		rc = git_odb_read(&object, odb_ptr(self), &oid);
	if (rc == GIT_OK) {
		vec[0].iov_base = hdr;
		vec[1].iov_base = (void *)git_odb_object_data(object);
		vec[1].iov_len = git_odb_object_size(object);
		rc = git_oid_fmt(hdr, git_odb_object_id(object));
	}
	if (rc == GIT_OK) {
		size_t remain = sizeof(hdr) - full_oidlen;
		int n = snprintf(hdr + full_oidlen, remain,
					" %s %zu\n",
					git_object_type2string(
						git_odb_object_type(object)),
					vec[1].iov_len);
		if (n > 0 && n < remain) {
			vec[0].iov_len = full_oidlen + (size_t)n;
		} else {
			err = errno;
			git_odb_object_free(object);
			croak("snprintf error: %s (%d)", strerror(err), n);
		}
	} else { /* caller retries */
		nvec = 0;
	}
	if (!err && nvec)
		err = writev_data(fd, nvec, vec);
	if (object)
		git_odb_object_free(object);
	if (err)
		croak("writev error: %s", strerror(err));

	return rc == GIT_OK;
}
