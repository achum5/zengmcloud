// HOW THE 3D GAME IS DRAWN ON THIS DEVICE: on the graphics card, all in one
// picture (see scene.ts) - today's drawing only where the device has no card
// fit for it or loses it (see Court3D) - and its frame rate shown over it or
// not (Global Settings, "3D Frame Rate"), with the button that copies the
// log under it (see runLog.ts).

const GPU_KEY = "court3dGpu";
const METER_KEY = "court3dMeter";

// (Today's drawing, told by hand - court3dGpu "off", no setting - to
// compare.)
export const gpuHere = (): boolean => {
	try {
		return localStorage.getItem(GPU_KEY) !== "off";
	} catch {
		return true;
	}
};

// (A device that tried the card, or today's drawing with its frame rate,
// back when that was a setting - court3dGpu "test" or "fps" - keeps the
// frame rate shown.)
export const meterHere = (): boolean => {
	try {
		const was = localStorage.getItem(GPU_KEY);
		return (
			localStorage.getItem(METER_KEY) === "1" || was === "test" || was === "fps"
		);
	} catch {
		return false;
	}
};

export const setMeter = (on: boolean) => {
	try {
		if (on) {
			localStorage.setItem(METER_KEY, "1");
		} else {
			localStorage.removeItem(METER_KEY);
			const was = localStorage.getItem(GPU_KEY);
			if (was === "test" || was === "fps") {
				localStorage.removeItem(GPU_KEY);
			}
		}
	} catch {
		// (Nowhere to keep it: not shown.)
	}
};

// THE PLAYERS' HEADS ON THIS DEVICE (Global Settings, "3D Heads"): his head
// built round his face's drawing, the drawing on the front of it, each part
// of his face its own 3D object (see headGeo.ts HeadTone.drawn,
// faceParts.ts); or his face's drawing, as ever (off, till it is turned
// on). The sculpted heads are gone: a device that had them has these.
// (Read once, kept: asked for each man each frame.)
const HEADS_KEY = "court3dHeads";
export const HEADS = {
	on: (() => {
		try {
			return localStorage.getItem(HEADS_KEY) !== null;
		} catch {
			return false;
		}
	})(),
	// (Built round his drawing: the only 3D heads there are.)
	get drawn() {
		return HEADS.on;
	},
};

export const setHeads = (on: boolean) => {
	HEADS.on = on;
	try {
		if (on) {
			localStorage.setItem(HEADS_KEY, "drawn");
		} else {
			localStorage.removeItem(HEADS_KEY);
		}
	} catch {
		// (Nowhere to keep it: for now only.)
	}
};
