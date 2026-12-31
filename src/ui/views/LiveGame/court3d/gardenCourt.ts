// The Garden's interlocking mark, redrawn in a square local frame.
// No external image load in the SVG-to-texture path.
export const gardenMark = (region?: string) =>
	region === "St. John's" || region === "St. John’s";

export const gardenLetters = [
	"M48 25H85V31H79V81Q79 99 55 99Q31 99 31 82V77H26V68H51V77H47V81Q47 89 55 89Q63 89 63 81V32H48Z",
	"M59 3V18H47Q47 10 38 10Q31 10 31 16Q31 21 42 25C54 29 60 34 60 47Q60 66 37 66Q31 66 26 63V65H14V46H26Q26 56 36 56Q45 56 45 49Q45 44 34 40C21 35 16 31 16 18Q16 1 37 1Q44 1 48 4V3Z",
] as const;
