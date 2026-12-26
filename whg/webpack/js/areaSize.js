/* The size of a container, stated where the user picks one (place#277): two
   places of the same name ("Yorkshire", "West Riding") differ most visibly by
   area. */

/** "About 15,800 km²"; '' when the figure is unusable. */
export function formatArea(km2) {
    const n = Number(km2);
    if (!(n > 0)) return '';
    if (n < 1) return 'under 1 km²';
    const rounded = Number(n.toPrecision(3));
    return `about ${rounded.toLocaleString('en-GB')} km²`;
}

/** The sentence for a gateway scope report; '' when it says nothing about size. */
export function describeScopeSize(scope) {
    if (!scope) return '';
    if (scope.applied === false) return 'This place has no boundary that can be searched inside. Choose another.';
    const size = formatArea(scope.container_area_km2);
    if (!size) return '';
    // h3-cover / h3-disc are areas of the covering cells, larger than the shape itself.
    const atMost = scope.container_area_basis && scope.container_area_basis !== 'indexed';
    return `Region covers ${atMost ? size.replace('about', 'at most about') : size}.`;
}
