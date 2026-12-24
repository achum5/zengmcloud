// What download.ts opens in a browser: a device that listens to a league's
// whole room again and again, with the library the game does it with.

import { initializeApp, deleteApp } from "firebase/app";
import { getAuth, signInAnonymously } from "firebase/auth";
import { collection, getFirestore, onSnapshot } from "firebase/firestore";

const { apiKey, projectId, code, times } = (globalThis as any).asked;
let bytes = 0;
let documents = 0;
for (let i = 0; i < times; i++) {
	const app = initializeApp({ apiKey, projectId }, `device-${i}`);
	await signInAnonymously(getAuth(app));
	await new Promise<void>((resolve, reject) => {
		const stop = onSnapshot(
			collection(getFirestore(app), "leagues", code, "control"),
			(snapshot) => {
				if (snapshot.metadata.fromCache) {
					return;
				}
				for (const doc of snapshot.docs) {
					documents += 1;
					const { data } = doc.data();
					bytes += data?.toUint8Array?.().length ?? data?.length ?? 0;
				}
				stop();
				resolve();
			},
			reject,
		);
	});
	await deleteApp(app);
}
(globalThis as any).read =
	`Read ${documents} documents, ${Math.round(bytes / 1000)} kB`;
