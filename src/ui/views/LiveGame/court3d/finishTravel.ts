// Horizontal travel through release, landing, and the first recovery step.
// The floor supplies braking only after touchdown.
export const finishTravel = (
	speed: number,
	airSeconds: number,
	room: number,
	brake: number,
) => {
	const air = Math.max(0, airSeconds);
	const space = Math.max(0, room);
	// v * air + v^2 / (2 * brake) <= space. This form avoids
	// subtracting nearly equal numbers when very little room remains.
	const limit =
		(2 * space) / (Math.sqrt(air * air + (2 * space) / brake) + air || 1);
	const v = Math.min(Math.max(0, speed), limit);
	return {
		speed: v,
		airDistance: v * air,
		brakeSeconds: v / brake,
		brakeDistance: (v * v) / (2 * brake),
	};
};
