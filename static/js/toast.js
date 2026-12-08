// Shared toast/banner helper used by app.js and race.js so errors and
// validation warnings from the backend surface as a dismissable banner
// instead of a browser alert() or an unhandled exception.

function showToast(message, type = "error") {
  const container = document.getElementById("toast-container");
  if (!container) return;
  const toast = document.createElement("div");
  toast.className = `toast toast-${type}`;
  toast.textContent = message;
  container.appendChild(toast);
  setTimeout(() => toast.remove(), 6000);
}
