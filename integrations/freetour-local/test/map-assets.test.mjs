import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';

// Official Leaflet 1.9.4 SRI from https://leafletjs.com/download.html
// A mismatched hash silently blocks the CSS and leaves map panes in document flow.
test('Leaflet CSS uses the official integrity value',()=>{
  const page=readFileSync(new URL('../public/planner.html',import.meta.url),'utf8');
  assert.match(page,/href="https:\/\/unpkg\.com\/leaflet@1\.9\.4\/dist\/leaflet\.css" integrity="sha256-p4NxAoJBhIIN\+hmNHrzRCf9tD\/miZyoHS5obTRR9BMY="/);
});
