// Action buttons need the API key. The first 401 opens a key form; the key is
// posted once to /api/ui/session, which answers with an HttpOnly cookie, and
// the refused action is then retried. The key is never stored by this script.
(function () {
  "use strict";
  var pending = null;
  var box = document.getElementById("keybox");
  var msg = document.getElementById("keymsg");
  function close() { if (box) { box.className = ""; } pending = null; }
  document.body.addEventListener("htmx:responseError", function (event) {
    var xhr = event.detail.xhr;
    if (xhr.status === 401 && box) {
      pending = event.detail.elt;
      msg.textContent = "";
      box.className = "open";
      document.getElementById("keyinput").focus();
    } else if (xhr.status === 403) {
      window.alert("Refused: the request was not same-origin.");
    } else {
      var flash = document.getElementById("flash");
      if (flash) {
        var text = "Request failed.";
        try { text = JSON.parse(xhr.responseText).error || text; } catch (e) {}
        flash.className = "bad";
        flash.textContent = text;
      }
    }
  });
  document.body.addEventListener("htmx:afterRequest", function (event) {
    var config = event.detail.requestConfig;
    if (event.detail.successful && config && config.verb === "post" &&
        config.path.indexOf("/api/ui/") === 0 && config.path !== "/api/ui/session") {
      var ok = document.getElementById("flash");
      if (ok && config.path === "/api/ui/settings") {
        ok.className = "good";
        ok.textContent = "Saved. Changes take effect on restart.";
      }
      window.htmx.trigger(document.body, "refresh");
    }
  });
  var cancel = document.getElementById("keycancel");
  if (cancel) { cancel.addEventListener("click", close); }
  var form = document.getElementById("keyform");
  if (form) {
    form.addEventListener("submit", function (event) {
      event.preventDefault();
      var input = document.getElementById("keyinput");
      var request = new XMLHttpRequest();
      request.open("POST", "/api/ui/session");
      request.setRequestHeader("Content-Type", "application/json");
      request.onload = function () {
        if (request.status === 200) {
          var retry = pending;
          input.value = "";
          close();
          if (retry) { window.htmx.trigger(retry, "click"); }
        } else {
          msg.textContent = "That key was not accepted.";
        }
      };
      request.onerror = function () { msg.textContent = "Request failed."; };
      request.send(JSON.stringify({ key: input.value }));
    });
  }
})();
