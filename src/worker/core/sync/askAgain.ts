// A READ THAT GOT NO ANSWER, ASKED AGAIN. Firestore gives up on a read the
// moment it thinks the line is gone, which a phone's is every so often. A
// league comes down in a hundred of them, and any one of them turned the whole
// download away. (Only for reads: anything that changes the room may have got
// there, its answer lost on the way back.)

const NO_ANSWER = new Set<unknown>([
	"unavailable",
	"deadline-exceeded",
	// The connection was started again meanwhile (untilReplaced.ts).
	"cancelled",
	"auth/network-request-failed",
]);

export const gotNoAnswer = (error: unknown) =>
	NO_ANSWER.has((error as { code?: unknown } | undefined)?.code);

const FOR_MS = 60_000;
const PAUSE_MS = 1000;

export const askAgain = async <T>(ask: () => Promise<T>): Promise<T> => {
	const till = performance.now() + FOR_MS;
	while (true) {
		try {
			return await ask();
		} catch (error) {
			if (!gotNoAnswer(error) || performance.now() > till) {
				throw error;
			}
		}
		await new Promise<void>((resolve) => {
			setTimeout(resolve, PAUSE_MS);
		});
	}
};
