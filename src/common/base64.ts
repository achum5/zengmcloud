// Bytes as letters, for text that has to hold some.

export const bytesToBase64 = (bytes: Uint8Array): string => {
	let binary = "";
	// (Some at a time: a call takes only so many arguments.)
	const CHUNK = 0x8000;
	for (let i = 0; i < bytes.length; i += CHUNK) {
		binary += String.fromCharCode(...bytes.subarray(i, i + CHUNK));
	}
	return btoa(binary);
};

export const base64ToBytes = (base64: string): Uint8Array<ArrayBuffer> => {
	// Built in where the browser has it (several times faster).
	const native = Uint8Array as unknown as {
		fromBase64?: (text: string) => Uint8Array<ArrayBuffer>;
	};
	if (typeof native.fromBase64 === "function") {
		return native.fromBase64(base64);
	}
	const binary = atob(base64);
	const bytes = new Uint8Array(binary.length);
	for (let i = 0; i < binary.length; i += 1) {
		bytes[i] = binary.charCodeAt(i);
	}
	return bytes;
};
