import override from "./override.ts";
import {
  defaultTeamColors,
  type FaceConfig,
  type FeatureInfo,
  type Overrides,
  type TeamColors,
} from "./common.ts";
import { colors } from "./generate.ts";
import { featureInfos, featureOps, featureSvg } from "./placement.ts";
import { deepCopy, isValidColor } from "./utils.ts";

const addWrapper = (svgString: string) => `<g>${svgString}</g>`;

const addTransform = (element: SVGGraphicsElement, newTransform: string) => {
  const oldTransform = element.getAttribute("transform");
  element.setAttribute(
    "transform",
    `${oldTransform ? `${oldTransform} ` : ""}${newTransform}`,
  );
};

const scaleStrokeWidthAndChildren = (
  element: SVGGraphicsElement,
  factor: number,
) => {
  if (element.tagName === "style") {
    return;
  }

  const strokeWidth = element.getAttribute("stroke-width");
  if (strokeWidth) {
    element.setAttribute(
      "stroke-width",
      String(parseFloat(strokeWidth) / factor),
    );
  }
  const children = element.childNodes as unknown as SVGGraphicsElement[];
  for (let i = 0; i < children.length; i++) {
    scaleStrokeWidthAndChildren(children[i]!, factor);
  }
};

const drawFeature = (
  svg: SVGSVGElement,
  face: FaceConfig,
  info: FeatureInfo,
) => {
  const featureSVGString = featureSvg(face, info.name);
  if (!featureSVGString) {
    return;
  }

  // One element per position, all measured alike
  const elements = info.positions.map(() => {
    svg.insertAdjacentHTML("beforeend", addWrapper(featureSVGString));
    return svg.lastChild as SVGGraphicsElement;
  });

  const placements = featureOps(face, info, elements[0]!.getBBox());
  for (const [i, ops] of placements.entries()) {
    for (const { transform, strokeFactor } of ops) {
      addTransform(elements[i]!, transform);
      if (strokeFactor !== undefined) {
        scaleStrokeWidthAndChildren(elements[i]!, strokeFactor);
      }
    }
  }
};

export const display = (
  container: HTMLElement | string | null,
  face: FaceConfig,
  overrides?: Overrides,
): void => {
  // Copy so neither overrides nor the hat/hair logic in drawFeature modify the caller's object
  face = deepCopy(face);
  override(face, overrides);

  // Colors get inserted into SVG markup, so replace any that could inject something else
  const safeColor = (color: unknown, fallback: string) =>
    isValidColor(color) ? color : fallback;
  face.body.color = safeColor(face.body.color, colors.white.skin[0]!);
  face.hair.color = safeColor(face.hair.color, colors.white.hair[0]!);
  for (const feature of [face.eyebrow, face.facialHair]) {
    if (feature?.color !== undefined) {
      feature.color = safeColor(feature.color, face.hair.color);
    }
  }
  face.head.shave = safeColor(face.head.shave, "rgba(0,0,0,0)");
  face.teamColors = defaultTeamColors.map((fallback, i) =>
    safeColor(face.teamColors?.[i], fallback),
  ) as TeamColors;

  const containerElement =
    typeof container === "string"
      ? document.getElementById(container)
      : container;
  if (!containerElement) {
    throw new Error("container not found");
  }
  containerElement.innerHTML = "";

  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  svg.setAttribute("version", "1.2");
  svg.setAttribute("baseProfile", "tiny");
  svg.setAttribute("width", "100%");
  svg.setAttribute("height", "100%");
  svg.setAttribute("viewBox", "0 0 400 600");
  svg.setAttribute("preserveAspectRatio", "xMinYMin meet");

  // Needs to be in the DOM here so getBBox will work
  containerElement.appendChild(svg);

  for (const info of featureInfos) {
    drawFeature(svg, face, info);
  }
};
