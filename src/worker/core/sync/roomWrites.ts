import {
	deleteDoc,
	doc,
	setDoc,
	type DocumentData,
	type DocumentReference,
	type Firestore,
	type SetOptions,
} from "firebase/firestore";
import { askCloud } from "./askCloud.ts";

// WHAT A DEVICE SAYS TO THE ROOM, SAID ONCE MORE WHEN ITS CLIENT IS REPLACED.
//
// Firestore keeps a write until its line is back. But a client that gets nowhere
// is terminated and a new one made (hardRestart in FirebaseTransport.ts), and a
// write still on its way in the old one is gone, and is never answered. A GM who
// tapped Ready while the line was down had a button grayed out till the page was
// loaded again, and a draft waiting for them that didn't say so (12-28, a test
// league); a chat message or a free agent offer was lost the same way.
//
// So each is kept here till it is answered, and what still waits goes out again
// from the new client, in the order it was said. Said twice is said once: every
// one of these writes the same thing to the same place.
//
// (One list for the page: there is one client, whatever league it is in.)

type Write = {
	ref: DocumentReference;
	send: (ref: DocumentReference) => Promise<void>;
	resolve: () => void;
	reject: (error: unknown) => void;
	// How often it has been sent.
	times: number;
};

const waiting = new Set<Write>();

const go = (write: Write) => {
	write.times += 1;
	const { times } = write;
	write.send(write.ref).then(
		() => {
			if (waiting.delete(write)) {
				write.resolve();
			}
		},
		(error) => {
			// (From a client replaced since: it is on its way again.)
			if (write.times === times && waiting.delete(write)) {
				write.reject(error);
			}
		},
	);
};

const say = (ref: DocumentReference, send: Write["send"]) => {
	const { promise, resolve, reject } = Promise.withResolvers<void>();
	const write: Write = { ref, send, resolve, reject, times: 0 };
	waiting.add(write);
	go(write);
	return { promise, write };
};

export const putDoc = (
	ref: DocumentReference,
	data: DocumentData,
	options?: SetOptions,
): Promise<void> =>
	say(ref, (to) => (options ? setDoc(to, data, options) : setDoc(to, data)))
		.promise;

export const dropDoc = (ref: DocumentReference): Promise<void> =>
	say(ref, deleteDoc).promise;

const isDenied = (error: unknown) =>
	(error as { code?: unknown } | undefined)?.code === "permission-denied";

// A document that is made once, by whoever is first, and never written over:
// whether that was this device.
export const makeDoc = async (
	ref: DocumentReference,
	data: DocumentData & { authorId: string },
): Promise<boolean> => {
	const { promise, write } = say(ref, (to) => setDoc(to, data));
	try {
		await promise;
		return true;
	} catch (error) {
		if (!isDenied(error)) {
			throw error;
		}
		if (write.times === 1) {
			return false;
		}
		// Sent twice, it may be its own first time that was there.
		const there = await askCloud(write.ref.firestore, write.ref);
		return there.data()?.authorId === data.authorId;
	}
};

// The client was replaced by this one. Says how many went out again.
export const sayAgain = (db: Firestore): number => {
	const again = [...waiting];
	for (const write of again) {
		write.ref = doc(db, write.ref.path);
		go(write);
	}
	return again.length;
};
