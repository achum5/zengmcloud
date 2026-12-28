import {
	type DocumentData,
	type DocumentReference,
	type DocumentSnapshot,
	type Firestore,
} from "firebase/firestore";
import { runTransaction } from "./untilReplaced.ts";

const READ = new Error("Read");

// What the cloud has of a document now.
//
// getDocFromServer isn't that for a document this device also listens to:
// Firebase answers it with what the listener last heard, and asks nobody. A
// listener that has gone quiet, as a phone's does, then says the same old
// thing however often it's asked (12-28, a test league with nothing wrong with
// its connection: the computer in charge of simming lost the race to upload a
// sim and asked 17 times where the league was, and each time was told the
// version it already had).
//
// Read in a transaction it's a request of its own, beside the connection the
// listeners share. Nothing is written: the transaction is left once it's read.
export const askCloud = async (
	db: Firestore,
	ref: DocumentReference<DocumentData>,
): Promise<DocumentSnapshot<DocumentData>> => {
	let snapshot: DocumentSnapshot<DocumentData> | undefined;
	try {
		await runTransaction(
			db,
			async (transaction) => {
				snapshot = await transaction.get(ref);
				throw READ;
			},
			{ maxAttempts: 1 },
		);
	} catch (error) {
		if (error !== READ) {
			throw error;
		}
	}
	return snapshot!;
};
