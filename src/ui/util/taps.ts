import { useViewData } from "./viewManager.tsx";

// EVERY TAP, ON A TOUCH SCREEN: shown the moment a finger is on something, and
// answered the moment it lifts.
//
// Left to itself iOS Safari turns a tap into a click late, and now and then
// not at all:
// - it can wait a third of a second for a second tap (a double tap zooms),
//   whenever it thinks the page isn't at its own scale;
// - it first pretends a mouse came over the link, and when anything that can
//   be tapped appears on the page just then (a new line in the ticker, a
//   table filling in), it takes the tap for a look and drops the click. The
//   second tap goes through;
// - and nothing on the page says that a finger is down.
//
// So a plain tap on something made to be tapped (a link inside the game, a
// button, a checkbox) is sent by us, as the finger lifts, with the same mouse
// events before it that a browser sends. Everything else is left to the
// browser: text fields and lists to pick from, links out of the game, a tap
// that stops a scroll, a press and hold (linkPreview.ts), a drag.
//
// What a finger is on has data-pressed, for its look (hover.scss, TAPPED). A
// link keeps it till its page is there.
//
// (No setTimeout under 400 ms in touchstart: Safari holds the tap back till
// such a timer has run.)

// How far a finger can wander and still be tapping, px.
const MOVE_PX = 10;
// Down this long, it's showing: under a finger that's starting to scroll
// nothing lights up.
const SHOW_MS = 40;
// Shown at least this long, however quick the tap.
const SHOWN_MS = 120;
// A link's page should be there by now.
const PAGE_MS = 10_000;
// What the finger is on was still scrolling this long ago: the tap stops it.
const SCROLL_MS = 120;
// Longer than this, it wasn't a tap.
const LONG_MS = 1000;

// (A table's column heads sort it. The cell round a table's checkbox or button
// is that checkbox or button too: DataTable's Row.tsx.)
const PRESSABLE =
	"a[href], button, [role=button], summary, label, input[type=checkbox], input[type=radio], th[tabindex], td[data-no-row-highlight]";

const isToggle = (el: Element | null) =>
	el instanceof HTMLInputElement &&
	(el.type === "checkbox" || el.type === "radio");

// What a finger there is on, if it's something made to be tapped.
export const pressableAt = (
	target: EventTarget | null,
): HTMLElement | undefined => {
	const el =
		target instanceof Element ? target.closest<HTMLElement>(PRESSABLE) : null;
	if (
		!el ||
		el.matches(":disabled, .disabled, [aria-disabled=true]") ||
		(el instanceof HTMLLabelElement &&
			(!isToggle(el.control) || (el.control as HTMLInputElement).disabled))
	) {
		return;
	}
	return el;
};

// Whether its click is ours to send.
export const isOurs = (el: HTMLElement) => {
	if (el.closest("[data-native-tap]")) {
		return false;
	}
	if (el instanceof HTMLAnchorElement && el.hasAttribute("href")) {
		return (
			el.origin === window.location.origin &&
			!el.target.startsWith("_") &&
			!el.hasAttribute("download") &&
			el.rel !== "external"
		);
	}
	return true;
};

const typing = () => {
	const el = document.activeElement;
	return (
		el instanceof HTMLElement &&
		(el.isContentEditable ||
			(el.matches("input, textarea, select") && !isToggle(el)))
	);
};

let installed = false;

export const installTaps = () => {
	if (installed || typeof document === "undefined") {
		return;
	}
	installed = true;

	let shown: HTMLElement | undefined;
	let shownAt = 0;
	let unsubscribe: (() => void) | undefined;
	const hide = () => {
		shown?.removeAttribute("data-pressed");
		shown = undefined;
		unsubscribe?.();
		unsubscribe = undefined;
	};
	const show = (el: HTMLElement) => {
		if (shown !== el) {
			hide();
			shown = el;
			shownAt = performance.now();
			el.setAttribute("data-pressed", "");
		}
	};

	let press:
		| { el: HTMLElement; id: number; x: number; y: number; at: number }
		| undefined;
	const cancel = () => {
		press = undefined;
		hide();
	};

	let scrolled: { target: EventTarget | null; at: number } | undefined;
	window.addEventListener(
		"scroll",
		(event) => {
			scrolled = { target: event.target, at: performance.now() };
		},
		{ capture: true, passive: true },
	);

	document.addEventListener(
		"touchstart",
		(event) => {
			cancel();
			const touch = event.touches[0];
			const el = pressableAt(event.target);
			if (!touch || !el || event.touches.length !== 1) {
				return;
			}
			const at = performance.now();
			if (
				scrolled &&
				at - scrolled.at < SCROLL_MS &&
				scrolled.target instanceof Node &&
				scrolled.target.contains(el)
			) {
				return;
			}
			const mine = {
				el,
				id: touch.identifier,
				x: touch.clientX,
				y: touch.clientY,
				at,
			};
			press = mine;
			const tick = () => {
				if (press !== mine) {
					return;
				}
				if (performance.now() - at >= SHOW_MS) {
					show(el);
				} else {
					requestAnimationFrame(tick);
				}
			};
			requestAnimationFrame(tick);
		},
		{ capture: true, passive: true },
	);

	document.addEventListener(
		"touchmove",
		(event) => {
			const touch = event.touches[0];
			if (
				press &&
				(!touch ||
					Math.hypot(touch.clientX - press.x, touch.clientY - press.y) >
						MOVE_PX)
			) {
				cancel();
			}
		},
		{ capture: true, passive: true },
	);
	document.addEventListener("touchcancel", cancel, {
		capture: true,
		passive: true,
	});
	// (Android's long-press menu.)
	document.addEventListener("contextmenu", cancel, { capture: true });

	// What our last tap left the pretended mouse on.
	let over: Element | undefined;
	const send = (target: Element, touch: Touch) => {
		const mouse = (type: string, relatedTarget: Element | null = null) =>
			new MouseEvent(type, {
				bubbles: true,
				cancelable: true,
				composed: true,
				view: window,
				detail: type === "click" || type.startsWith("moused") ? 1 : 0,
				clientX: touch.clientX,
				clientY: touch.clientY,
				screenX: touch.screenX,
				screenY: touch.screenY,
				relatedTarget,
			});
		if (over !== target) {
			const from = over?.isConnected ? over : null;
			over = target;
			from?.dispatchEvent(mouse("mouseout", target));
			target.dispatchEvent(mouse("mouseover", from));
		}
		for (const type of ["mousemove", "mousedown", "mouseup", "click"]) {
			target.dispatchEvent(mouse(type));
		}
	};

	// On the way up, after the page's own touch handlers: one that has taken
	// the touch for itself (a hold, a swipe) says so by preventDefault.
	document.addEventListener(
		"touchend",
		(event) => {
			const mine = press;
			press = undefined;
			const touch = event.changedTouches[0];
			if (
				!mine ||
				!touch ||
				touch.identifier !== mine.id ||
				event.touches.length > 0 ||
				event.defaultPrevented ||
				!mine.el.isConnected
			) {
				hide();
				return;
			}
			const { el } = mine;
			show(el);
			const showing = shownAt;

			const { target } = event;
			if (
				isOurs(el) &&
				event.cancelable &&
				target instanceof Element &&
				performance.now() - mine.at < LONG_MS &&
				!typing()
			) {
				event.preventDefault();
				send(target, touch);
			}

			// (One quicker than a frame isn't seen.)
			const done = () => {
				if (shown === el && shownAt === showing) {
					hide();
				}
			};
			window.setTimeout(
				() => {
					if (shown !== el || shownAt !== showing) {
						return;
					}
					if (
						el instanceof HTMLAnchorElement &&
						useViewData.getState().loading
					) {
						unsubscribe = useViewData.subscribe((state) => {
							if (!state.loading) {
								done();
							}
						});
						window.setTimeout(done, PAGE_MS);
					} else {
						done();
					}
				},
				Math.max(SHOWN_MS - (performance.now() - shownAt), SHOWN_MS / 2),
			);
		},
		{ passive: false },
	);
};
