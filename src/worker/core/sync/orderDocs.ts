import {
	doc,
	getDocFromServer,
	onSnapshot,
	runTransaction,
	serverTimestamp,
	type Firestore,
} from "firebase/firestore";
import { getAuth } from "firebase/auth";
import type { OrderAnswer, ServerOrder } from "../../../common/leagueServer.ts";
import type { getFirebaseApp } from "./firebaseApp.ts";

// Orders to a league's server (serverOrders.ts), as its room keeps them.

const orderRef = (db: Firestore, code: string, id: string) =>
	doc(db, "leagues", code, "orders", id);

// (In a transaction, which fails offline where a plain write would wait in the
// queue and go out whenever: a sim asked for is wanted now or not.)
export const putOrder = async (
	db: Firestore,
	code: string,
	id: string,
	{ tid, name, param, key, uid }: ServerOrder,
) => {
	await runTransaction(db, async (transaction) => {
		transaction.set(orderRef(db, code, id), {
			tid,
			name,
			param: JSON.stringify(param ?? null),
			...(key === undefined ? {} : { key }),
			...(uid === undefined ? {} : { uid }),
			answer: null,
			at: serverTimestamp(),
		});
	});
};

export const readAnswer = async (
	db: Firestore,
	code: string,
	id: string,
): Promise<OrderAnswer | undefined> =>
	(await getDocFromServer(orderRef(db, code, id))).data()?.answer ?? undefined;

export const onAnswer = (
	db: Firestore,
	code: string,
	id: string,
	answered: (answer: OrderAnswer) => void,
	heard: () => void = () => {},
) =>
	onSnapshot(
		orderRef(db, code, id),
		(snapshot) => {
			heard();
			const answer = snapshot.data()?.answer;
			if (answer) {
				answered(answer);
			}
		},
		(error) => {
			console.error("Order answer subscription failed", error);
		},
	);

// False: it didn't come.
export const callServer = async (
	app: ReturnType<typeof getFirebaseApp>,
	code: string,
	url: string,
) => {
	const user = getAuth(app).currentUser;
	if (!user) {
		return false;
	}
	const { ok } = await fetch(`${url}/wake/${code}`, {
		method: "POST",
		headers: { Authorization: `Bearer ${await user.getIdToken()}` },
	});
	return ok;
};
