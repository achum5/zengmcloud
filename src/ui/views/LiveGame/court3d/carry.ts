// PIXELS CARRIED FROM THE PAGE TO THE COURT ON A THREAD OF ITS OWN (see
// threadWire.ts): as plain bytes where they arrive; else in a Blob; else as
// text, a byte a character - whichever the court's worker was seen to get
// when it was asked whether it could draw here (see courtHost.ts
// courtThreadHere). In Safari on Alex's iPhone (iOS 18.7, 12-14) a message
// from the page with bytes in it never came to the worker - handed over or
// copied, no error either side - while every message without did.

export type Carrier = "bytes" | "blob" | "text";
export const CARRIERS: readonly Carrier[] = ["bytes", "blob", "text"];

export type Carried =
	| { how: "bytes"; v: ArrayBuffer }
	| { how: "blob"; v: Blob }
	| { how: "text"; v: string };

// A test of each, sent before the question whether it can draw here (see
// courtHost.ts): those that come back right before its answer arrive. As big
// as a head's drawing's pixels (240 x 360), every byte in it - not a few
// bytes that might come where a picture's would not.
const TEST_BYTES = 240 * 360 * 4;
const testByte = (i: number) => (i * 37 + (i >> 8)) & 255;
export const carryTest = (how: Carrier): Carried => {
	const px = new Uint8ClampedArray(TEST_BYTES);
	for (let i = 0; i < px.length; i++) {
		px[i] = testByte(i);
	}
	return carried(px, how);
};

// (Text: 32k characters a call to String.fromCharCode, well inside any
// engine's limit on arguments.)
const TEXT_STEP = 0x8000;
export const carried = (px: Uint8ClampedArray, how: Carrier): Carried => {
	switch (how) {
		case "bytes":
			// (A fresh copy, not a picture's own read-back buffer.)
			return { how, v: px.slice().buffer };
		case "blob":
			return { how, v: new Blob([px.slice()]) };
		case "text": {
			const parts: string[] = [];
			for (let i = 0; i < px.length; i += TEXT_STEP) {
				parts.push(
					String.fromCharCode.apply(
						null,
						px.subarray(i, i + TEXT_STEP) as unknown as number[],
					),
				);
			}
			return { how, v: parts.join("") };
		}
	}
};

export const uncarried = async (
	c: Carried,
): Promise<Uint8ClampedArray<ArrayBuffer>> => {
	switch (c.how) {
		case "bytes":
			return new Uint8ClampedArray(c.v);
		case "blob":
			return new Uint8ClampedArray(await c.v.arrayBuffer());
		case "text": {
			const px = new Uint8ClampedArray(c.v.length);
			for (let i = 0; i < px.length; i++) {
				px[i] = c.v.charCodeAt(i);
			}
			return px;
		}
	}
};

// (The test's bytes, as they came: the same?)
export const carriedRight = async (c: Carried): Promise<boolean> => {
	try {
		const px = await uncarried(c);
		if (px.length !== TEST_BYTES) {
			return false;
		}
		for (let i = 0; i < px.length; i++) {
			if (px[i] !== testByte(i)) {
				return false;
			}
		}
		return true;
	} catch {
		return false;
	}
};
