// fetch() that waits and asks again when a public Atlas endpoint says it is momentarily busy
// (search/atlas_access.py: 429 with a short Retry-After while every public slot is taken).
// A longer Retry-After is a rate limit: handed straight back to the caller.
const MAX_WAIT_SECONDS = 5;
const TRIES = 3;

export async function politeFetch(url, init, tries = TRIES) {
    for (let attempt = 1; ; attempt += 1) {
        const r = await fetch(url, init);
        const wait = Number(r.headers.get('Retry-After'));
        if (r.status !== 429 || attempt >= tries || !(wait > 0 && wait <= MAX_WAIT_SECONDS)) return r;
        await new Promise((resolve) => setTimeout(resolve, wait * 1000));
    }
}
