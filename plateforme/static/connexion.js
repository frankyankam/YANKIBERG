// Affiche le message d'erreur transmis par le serveur dans l'adresse (?erreur=...)
const code = new URLSearchParams(location.search).get("erreur");
if (code) {
  const zone = document.getElementById("erreur");
  zone.textContent = code === "bloque"
    ? "Trop d'essais : connexion bloquée pendant 5 minutes."
    : "Identifiant ou mot de passe incorrect.";
  zone.hidden = false;
}
