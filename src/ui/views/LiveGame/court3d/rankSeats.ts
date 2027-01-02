import type { Bowl } from "./bowlData.ts";

// Keep the seeded preferences within each bank. Rank once at crowd creation
// so the same seats empty in reverse order as fans leave.
export const rankSeats = (
	bowl: Bowl,
	crowd: { seat: Uint16Array; wants: Uint16Array; fill: number },
	spare: Uint8Array,
) => {
	const order = Array.from({ length: bowl.seats }, (_, i) => i);
	order.sort((a, b) =>
		spare[a]! - spare[b]! || crowd.seat[a * 4 + 1]! - crowd.seat[b * 4 + 1]!,
	);
	for (const [rank, i] of order.entries()) {
		crowd.seat[i * 4 + 1] = rank;
		crowd.wants[rank] = rank;
	}
};
