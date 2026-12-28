import {
	getCountFromServer as sdkCount,
	getDocFromServer as sdkDoc,
	getDocsFromServer as sdkDocs,
	runTransaction as sdkTransaction,
} from "firebase/firestore";

// ASKED OF A CLIENT THAT IS REPLACED BEFORE IT ANSWERS (hardRestart in
// FirebaseTransport.ts), it never does: a terminated client drops what it was
// asked and says nothing. Whoever waited on it without a time limit waited for
// good - a room whose device in charge never put up another checkpoint, a league
// glance that stood still from then on - and whoever had one waited it out.
//
// So these answer when the client is replaced, as any call that didn't get
// through. Not asked again from here: what a transaction decides was decided from
// what was known then, and its caller looks again first. (It may have got
// there all the same, as with any answer lost on the way back.) What only has to
// be said, whenever, is said again: roomWrites.ts.

const waiting = new Set<() => void>();

const untilReplaced = <T>(asked: Promise<T>): Promise<T> => {
	const { promise, reject } = Promise.withResolvers<never>();
	const lose = () => {
		reject(
			Object.assign(new Error("The connection was started again"), {
				code: "cancelled",
			}),
		);
	};
	waiting.add(lose);
	return Promise.race([asked, promise]).finally(() => {
		waiting.delete(lose);
	});
};

export const clientReplaced = () => {
	for (const lose of waiting) {
		lose();
	}
};

export const runTransaction: typeof sdkTransaction = (...args) =>
	untilReplaced(sdkTransaction(...args));
export const getDocFromServer: typeof sdkDoc = (...args) =>
	untilReplaced(sdkDoc(...args));
export const getDocsFromServer: typeof sdkDocs = (...args) =>
	untilReplaced(sdkDocs(...args));
export const getCountFromServer: typeof sdkCount = (...args) =>
	untilReplaced(sdkCount(...args));
