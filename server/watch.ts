// The server's side of the thread that watches it (guard.ts).

import { Worker } from "node:worker_threads";
import type { GuardData, Looked } from "./guard.ts";

export class Watch {
	private shared = new BigInt64Array(new SharedArrayBuffer(16));
	private thread: Worker;
	private asked = 0;
	private answers = new Map<number, (looked: Looked) => void>();
	// It's known whether the server is shut.
	readonly ready: Promise<unknown>;

	constructor(code: string | URL, data: Omit<GuardData, "shared">) {
		this.thread = new Worker(
			typeof code === "string"
				? new URL(`data:text/javascript,${encodeURIComponent(code)}`)
				: code,
			{ workerData: { ...data, shared: this.shared } satisfies GuardData },
		);
		this.thread.on("message", (looked: Looked) => {
			this.answers.get(looked.asked)?.(looked);
			this.answers.delete(looked.asked);
		});
		// (Nothing runs unwatched.)
		this.thread.on("error", (error) => {
			console.error("The guard failed", error);
			process.exit(1);
		});
		this.ready = this.ask(0);
	}

	private ask(number: number) {
		return new Promise<Looked>((resolve) => {
			this.answers.set(number, resolve);
			this.thread.postMessage(number);
		});
	}

	// Has the costs looked at. Whether they could be.
	async look() {
		this.asked += 1;
		return (await this.ask(this.asked)).counted;
	}

	// Till when the server is shut.
	get shutTill() {
		return Number(Atomics.load(this.shared, 1)) || undefined;
	}

	// A turn is on its way, and still getting somewhere.
	alive() {
		Atomics.store(this.shared, 0, BigInt(Date.now()));
	}

	done() {
		Atomics.store(this.shared, 0, 0n);
	}
}
