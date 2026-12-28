// ONE AFTER ANOTHER, IN THE ORDER THEY WERE MADE.
//
// What somebody changes waits for the connection, or to catch up, before it is
// done (worker/index.ts), and each change looks for itself whether it can go.
// So two made one right after the other could go the other way round: the second
// lineup first, and then the first one over it.

export type Place = {
	// Whoever came before has gone ahead.
	turn: () => Promise<void>;
	// This one has gone ahead, or won't. As often as wanted.
	leave: () => void;
};

export const makeLine = (): (() => Place) => {
	let last: Promise<void> = Promise.resolve();
	return () => {
		const before = last;
		const { promise, resolve } = Promise.withResolvers<void>();
		last = before.then(() => promise);
		return { turn: () => before, leave: resolve };
	};
};
