/* dse-server console client script: guided page tour + modal helpers.
 * All user actions use Bootstrap modal dialogs rather than native browser popups.
 */
(function () {
  "use strict";

  function initTour() {
    var startBtn = document.querySelector("[data-tour-start]");
    if (!startBtn) return;

    var steps = Array.prototype.slice
      .call(document.querySelectorAll("[data-tour]"))
      .sort(function (a, b) {
        return Number(a.getAttribute("data-tour")) - Number(b.getAttribute("data-tour"));
      });
    if (steps.length === 0) return;

    startBtn.hidden = false;
    var body = document.body;
    var lblPrev = body.getAttribute("data-tour-prev") || "Prev";
    var lblNext = body.getAttribute("data-tour-next") || "Next";
    var lblDone = body.getAttribute("data-tour-done") || "Done";
    var lblClose = body.getAttribute("data-tour-close") || "Close";

    var overlay = null;
    var ring = null;
    var pop = null;
    var idx = 0;

    function cleanup() {
      if (overlay) overlay.remove();
      if (ring) ring.remove();
      if (pop) pop.remove();
      overlay = ring = pop = null;
      window.removeEventListener("resize", position);
      window.removeEventListener("keydown", onKey);
    }

    function onKey(e) {
      if (e.key === "Escape") cleanup();
      else if (e.key === "ArrowRight" && idx + 1 < steps.length) {
        idx += 1;
        render();
      } else if (e.key === "ArrowLeft" && idx > 0) {
        idx -= 1;
        render();
      }
    }

    function position() {
      if (!ring || !pop) return;
      var el = steps[idx];
      var r = el.getBoundingClientRect();
      var pad = 4;
      ring.style.left = Math.max(0, r.left - pad) + "px";
      ring.style.top = Math.max(0, r.top - pad) + "px";
      ring.style.width = r.width + pad * 2 + "px";
      ring.style.height = r.height + pad * 2 + "px";

      var top = r.bottom + 12;
      if (top + pop.offsetHeight > window.innerHeight - 12) {
        top = Math.max(12, r.top - pop.offsetHeight - 12);
      }
      var left = Math.min(Math.max(12, r.left), window.innerWidth - pop.offsetWidth - 12);
      pop.style.top = top + "px";
      pop.style.left = left + "px";
    }

    function render() {
      var el = steps[idx];
      el.scrollIntoView({ block: "nearest", behavior: "smooth" });
      var title = el.getAttribute("data-tour-title") || "";
      var text = el.getAttribute("data-tour-text") || "";

      pop.textContent = "";
      var head = document.createElement("div");
      head.className = "cc-tour-head";
      var h = document.createElement("h3");
      h.className = "cc-tour-title";
      h.textContent = title || (idx + 1) + " / " + steps.length;
      var closeBtn = document.createElement("button");
      closeBtn.type = "button";
      closeBtn.className = "btn-close";
      closeBtn.setAttribute("aria-label", lblClose);
      closeBtn.addEventListener("click", cleanup);
      head.appendChild(h);
      head.appendChild(closeBtn);

      var bodyEl = document.createElement("div");
      bodyEl.className = "cc-tour-text";
      bodyEl.textContent = text;

      var foot = document.createElement("div");
      foot.className = "cc-tour-foot";
      var count = document.createElement("span");
      count.className = "cc-tour-count";
      count.textContent = (idx + 1) + " / " + steps.length;
      foot.appendChild(count);

      if (idx > 0) {
        var prevBtn = document.createElement("button");
        prevBtn.type = "button";
        prevBtn.className = "btn btn-sm btn-outline-secondary";
        prevBtn.textContent = lblPrev;
        prevBtn.addEventListener("click", function () {
          idx -= 1;
          render();
        });
        foot.appendChild(prevBtn);
      }

      var nextBtn = document.createElement("button");
      nextBtn.type = "button";
      nextBtn.className = "btn btn-sm btn-primary";
      nextBtn.textContent = idx + 1 < steps.length ? lblNext : lblDone;
      nextBtn.addEventListener("click", function () {
        if (idx + 1 < steps.length) {
          idx += 1;
          render();
        } else {
          cleanup();
        }
      });
      foot.appendChild(nextBtn);

      pop.appendChild(head);
      pop.appendChild(bodyEl);
      pop.appendChild(foot);
      position();
    }

    startBtn.addEventListener("click", function () {
      cleanup();
      idx = 0;
      overlay = document.createElement("div");
      overlay.className = "cc-tour-block";
      overlay.addEventListener("click", cleanup);
      ring = document.createElement("div");
      ring.className = "cc-tour-ring";
      pop = document.createElement("div");
      pop.className = "cc-tour-pop";
      document.body.appendChild(overlay);
      document.body.appendChild(ring);
      document.body.appendChild(pop);
      window.addEventListener("resize", position);
      window.addEventListener("keydown", onKey);
      render();
    });
  }

  document.addEventListener("DOMContentLoaded", initTour);
})();
