import { fetchUserURL } from "../../common/fetchUserURL.ts";
import { piecesToFile } from "./piecesToFile.ts";

const RETRY_DELAYS = [1000, 3000, 8000, 15000];

const sleep = (ms: number) =>
	new Promise<void>((resolve) => {
		setTimeout(resolve, ms);
	});

let letGoOfLast: (() => Promise<void>) | undefined;

// The file downloaded last isn't needed anymore.
export const letGoOfDownload = async () => {
	await letGoOfLast?.();
	letGoOfLast = undefined;
};

// A file from a URL the user entered, downloaded whole before it's read (it's
// read twice: checked, then imported). A big one goes to the device's storage.
// A download cut off goes on from where it was, if the server can do that, or
// from the start. The file is good until the next one, or letGoOfDownload.
export const downloadURL = async (
	url: string,
	onPercent: (percent: number) => void,
): Promise<Blob> => {
	await letGoOfDownload();
	let tries = 0;
	startOver: while (true) {
		const pieces = piecesToFile();
		let received = 0;
		let total: number | undefined;
		while (true) {
			// (Outside the try below: the first answer's error is the user's to
			// read.)
			let response: Response;
			if (received === 0) {
				response = await fetchUserURL(url);
				const size = Number(response.headers.get("content-length"));
				// (A server that compresses what it sends says how big that is.)
				if (size > 0 && !response.headers.get("content-encoding")) {
					total = size;
				}
			} else {
				try {
					response = await fetch(url, {
						headers: { Range: `bytes=${received}-` },
					});
				} catch {
					response = Response.error();
				}
				// (Another length than what's left: the file isn't the same anymore.)
				const size = Number(response.headers.get("content-length"));
				if (
					response.status !== 206 ||
					(size > 0 && total !== undefined && size !== total - received)
				) {
					await pieces.remove();
					continue startOver;
				}
			}

			if (response.body === null) {
				throw new Error("Response body is null");
			}
			const reader = response.body.getReader();
			while (true) {
				let result;
				try {
					result = await reader.read();
				} catch (error) {
					const delay = RETRY_DELAYS[tries];
					tries += 1;
					if (delay === undefined) {
						await pieces.remove();
						throw new Error(
							"The download was cut off. Check your connection and try again.",
							{ cause: error },
						);
					}
					console.log("Download cut off, trying again", received, error);
					await sleep(delay);
					break;
				}

				if (result.done) {
					letGoOfLast = pieces.remove;
					return pieces.finish("");
				}
				await pieces.write(result.value);
				received += result.value.length;
				if (total !== undefined) {
					onPercent(Math.min(100, Math.round((received / total) * 100)));
				}
			}
		}
	}
};
