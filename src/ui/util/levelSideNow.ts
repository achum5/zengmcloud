// The side of a pro league with a college level the screen is on now ("pro",
// "college"; undefined with no college level), for code outside React -
// notifications (showNotification.ts). Kept by the Pro/College switch
// (components/Controller/LevelSwitch.tsx).
let side: "pro" | "college" | undefined;

export const getLevelSideNow = () => side;

export const setLevelSideNow = (value: "pro" | "college" | undefined) => {
	side = value;
};
