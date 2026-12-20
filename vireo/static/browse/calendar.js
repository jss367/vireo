/* Browse: timeline calendar heatmap. ES module (see
   browse/README.md). */
import { searchLaneSeq, state } from './state.js';
import { VireoFilter, speciesNavigation, safeFetch, searchLaneHeaders } from './shared.js';
import { getBrowseRules } from './loading.js';
import { appendVisualScopeParams } from './view-controls.js';

/* ---------- Calendar Heatmap ---------- */
export function toggleTimelineMode() {
  state.timelineMode = !state.timelineMode;
  const date = speciesNavigation.selection()?.dates?.id;
  if (state.timelineMode && date && date !== 'none') state.calendarYear = Number(date.slice(0, 4));
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('calToggle'));
  btn.style.color = state.timelineMode ? 'var(--accent)' : 'var(--text-muted)';
  btn.style.borderColor = state.timelineMode ? 'var(--accent)' : 'var(--border-secondary)';

  var container = /** @type {HTMLElement} */ (document.getElementById('calendarContainer'));
  if (state.timelineMode) {
    container.classList.add('active');
    loadCalendarData();
  } else {
    container.classList.remove('active');
  }
}

function buildCalendarParams() {
  var params = new URLSearchParams();
  params.set('year', String(state.calendarYear));
  if (state.activeFolderId) params.set('folder_id', String(state.activeFolderId));
  // Dashboard-scoped Browse composes the collection with active filters —
  // without this the calendar shows counts from the whole workspace/folder
  // and a day-click applies a date chip based on photos not in the collection.
  if (state.activeCollectionId && state.dashboardCollectionScope) {
    params.set('collection_id', String(state.activeCollectionId));
  }
  // The heatmap and Dates are two pickers for the same constraint.
  // Keep user-authored timestamp rules and omit only that constraint.
  var rules = getBrowseRulesWithoutPeriod();
  if (rules) params.set('rules', JSON.stringify(rules));
  appendVisualScopeParams(params);
  return params;
}

function reconcileCalendarLoadRenders() {
  var gen = state.calendarDataLoadGen;
  while (gen > state.calendarRenderDecisionGen) {
    var loadState = state.calendarDataLoadStates[gen];
    if (!loadState || loadState.status === 'pending') return;
    if (loadState.status === 'success' && loadState.data) {
      var currentKey = buildCalendarParams().toString();
      state.calendarRenderDecisionGen = gen;
      if (loadState.key === currentKey) {
        state.calendarData = loadState.data;
        renderCalendar();
      }
      Object.keys(state.calendarDataLoadStates).forEach(function(key) {
        if (Number(key) <= state.calendarDataLoadGen) delete state.calendarDataLoadStates[key];
      });
      return;
    }
    gen--;
  }
}

export async function loadCalendarData() {
  var gen = ++state.calendarDataLoadGen;
  var params = buildCalendarParams();
  state.calendarDataLoadStates[gen] = {
    status: 'pending',
    key: params.toString()
  };

  try {
    var data = await safeFetch('/api/photos/calendar?' + params.toString(), {
      headers: searchLaneHeaders(
        'calendar', searchLaneSeq(state.calendarLane, params.toString())),
    });
    var loadState = state.calendarDataLoadStates[gen];
    if (!loadState) return data;
    loadState.status = 'success';
    loadState.data = data;
    reconcileCalendarLoadRenders();
    return data;
  } catch(e) {
    var failedState = state.calendarDataLoadStates[gen];
    if (failedState) {
      failedState.status = 'failure';
      reconcileCalendarLoadRenders();
    }
    return null;
  }
}

function getBrowseRulesWithoutPeriod() {
  var rules = getBrowseRules();
  if (!rules || !rules.rules) return rules;
  var kept = rules.rules.filter(function(r) {
    return !(r && !Array.isArray(r.rules) && r.field === 'capture_period');
  });
  if (!kept.length) return null;
  return { mode: rules.mode || 'all', rules: kept };
}

function renderCalendar() {
  if (!state.calendarData) return;

  /** @type {HTMLElement} */ (document.getElementById('calYearLabel')).textContent = String(state.calendarData.year);
  /** @type {HTMLButtonElement} */ (document.getElementById('calYearPrev')).disabled = state.calendarData.year <= state.calendarData.min_year;
  /** @type {HTMLButtonElement} */ (document.getElementById('calYearNext')).disabled = state.calendarData.year >= state.calendarData.max_year;

  // Compute intensity thresholds from data
  var counts = Object.values(state.calendarData.days);
  var maxCount = counts.length ? Math.max(...counts) : 0;
  var t1 = Math.max(1, Math.ceil(maxCount * 0.15));
  var t2 = Math.max(2, Math.ceil(maxCount * 0.40));
  var t3 = Math.max(3, Math.ceil(maxCount * 0.70));

  function getLevel(/** @type {number} */ count) {
    if (!count) return 0;
    if (count <= t1) return 1;
    if (count <= t2) return 2;
    if (count <= t3) return 3;
    return 4;
  }

  // Build month labels
  var months = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
  var monthLabels = /** @type {HTMLElement} */ (document.getElementById('calMonthLabels'));
  monthLabels.innerHTML = months.map(function(m) { return '<span>' + m + '</span>'; }).join('');

  // Build grid: 53 weeks x 7 days
  var grid = /** @type {HTMLElement} */ (document.getElementById('calGrid'));
  grid.innerHTML = '';

  var dayNames = ['Sun','Mon','Tue','Wed','Thu','Fri','Sat'];
  for (var d = 0; d < 7; d++) {
    var label = document.createElement('div');
    label.className = 'day-label';
    label.textContent = (d % 2 === 1) ? (dayNames[d] || '').charAt(0) : '';
    label.style.gridRow = String(d + 1);
    label.style.gridColumn = '1';
    grid.appendChild(label);
  }

  var jan1 = new Date(state.calendarData.year, 0, 1);
  var startDow = jan1.getDay();
  var isLeap = (state.calendarData.year % 4 === 0 && (state.calendarData.year % 100 !== 0 || state.calendarData.year % 400 === 0));
  var daysInYear = isLeap ? 366 : 365;

  const selected = speciesNavigation.selection()?.dates?.id;
  for (var i = 0; i < daysInYear; i++) {
    var dt = new Date(state.calendarData.year, 0, 1 + i);
    var dow = dt.getDay();
    var weekNum = Math.floor((i + startDow) / 7);
    var dateStr = dt.getFullYear() + '-' +
        String(dt.getMonth() + 1).padStart(2, '0') + '-' +
        String(dt.getDate()).padStart(2, '0');
    var count = state.calendarData.days[dateStr] || 0;
    var level = getLevel(count);

    var cell = document.createElement('div');
    cell.className = 'day-cell' + (level ? ' level-' + level : ' empty') +
        (selected === dateStr ? ' selected' : '');
    cell.style.gridRow = String(dow + 1);
    cell.style.gridColumn = String(weekNum + 2);
    cell.dataset.date = dateStr;
    cell.dataset.count = String(count);

    cell.addEventListener('click', function() {
      var d = this.dataset.date || '';
      if (speciesNavigation.selection()?.dates?.id === d) clearCalendarSelection();
      else selectCalendarDay(d);
    });

    cell.addEventListener('mouseenter', function(e) {
      var tip = /** @type {HTMLElement} */ (document.getElementById('dayTooltip'));
      var dateObj = new Date(this.dataset.date + 'T12:00:00');
      var formatted = dateObj.toLocaleDateString('en-US', { month: 'long', day: 'numeric', year: 'numeric' });
      var c = parseInt(this.dataset.count || '0');
      tip.textContent = formatted + ' \u2014 ' + c + ' photo' + (c !== 1 ? 's' : '');
      tip.style.display = 'block';
      tip.style.left = (e.clientX + 10) + 'px';
      tip.style.top = (e.clientY - 30) + 'px';
    });

    cell.addEventListener('mousemove', function(e) {
      var tip = /** @type {HTMLElement} */ (document.getElementById('dayTooltip'));
      tip.style.left = (e.clientX + 10) + 'px';
      tip.style.top = (e.clientY - 30) + 'px';
    });

    cell.addEventListener('mouseleave', function() {
      /** @type {HTMLElement} */ (document.getElementById('dayTooltip')).style.display = 'none';
    });

    grid.appendChild(cell);
  }
}

export function selectCalendarDay(/** @type {string} */ dateStr) {
  if (VireoFilter?.isReady()) speciesNavigation.setDate(dateStr);
}

export function clearCalendarSelection() {
  speciesNavigation.setDate(null);
}

export function calendarChangeYear(/** @type {number} */ delta) {
  if (delta < 0 && state.calendarData && state.calendarYear <= state.calendarData.min_year) return;
  if (delta > 0 && state.calendarData && state.calendarYear >= state.calendarData.max_year) return;
  state.calendarYear += delta;
  loadCalendarData();
}
