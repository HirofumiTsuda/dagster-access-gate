# The most of an answer that the gate reads (the answer to a mutation: its type, its run id).
MAX_RESPONSE = 1_048_576

# The most of a request that is taken in, in bytes. The gate reads the whole body (to find the mutations in it), and a
# GraphQL request is a few KB; a launch with a large run config is far below this.
MAX_REQUEST_BODY = 1_048_576
# Seconds that the body of a request may take to arrive. Not the time of the answer: a launch can be slow.
BODY_TIMEOUT = 30.0
