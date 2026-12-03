"""Budgeted native UID read on the existing isolated worker client.

The UID endpoint requires SPOT_ACCOUNT_READ. A denied/missing permission is
unavailable identity and is never replaced by the credential-scope hash.
"""
LEAF_ROLE = 'exchange.request_account_uid'
ENDPOINT = 'fetch_account_uid'


def collect_native_account_uid(exchange, *, consume_call, record_error, invoke_leaf):
    reservation = consume_call(ENDPOINT, return_reservation=True)
    if not reservation:
        raise ValueError('native account UID budget unavailable')
    request = exchange.request
    try:
        result = invoke_leaf(LEAF_ROLE, request,
            ('uid', ['spot', 'private'], 'GET', {'maxRetriesOnFailure': 0}),
            {'config': {'cost': 1}})
    except Exception:
        record_error(ENDPOINT, reservation)
        raise ValueError('native account UID request unavailable') from None
    if (type(result) is not dict or set(result) != {'uid'}
            or type(result['uid']) is not str or not 1 <= len(result['uid']) <= 64
            or not result['uid'].isascii() or not result['uid'].isdigit()):
        raise ValueError('original native UID string response required')
    # The scalar remains inside the enclosing wire phase/collector. The public
    # collection contains only the namespaced UID digest and provenance.
    return None
