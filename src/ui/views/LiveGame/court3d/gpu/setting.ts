// HOW THE 3D GAME IS DRAWN ON THIS DEVICE: on the graphics card, all in one
// picture (see scene.ts) - today's drawing only where the device has no card
// fit for it or loses it (see Court3D) - and its frame rate shown over it or
// not (Global Settings, "3D Frame Rate"), with the log under it (see
// runLog.ts) and, tapped, the card's test (see bench.ts).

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
