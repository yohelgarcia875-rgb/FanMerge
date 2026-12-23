const select = document.querySelector("#books");
const list = document.querySelector("#list");
const submit = document.querySelector("#export");
const message = document.querySelector("#status");
try {
  const response = await fetch("/api/library");
  if (!response.ok) throw new Error("Reabre FanMerge desde su acceso directo.");
  const {books} = await response.json();
  for (const book of books) select.add(new Option(book.title,book.id));
  if (!books.length) message.textContent = "Añade una obra a tu biblioteca para comenzar.";
} catch(error) {message.textContent = error.message;}
document.querySelector("#add").onclick = () => {
  const option = select.selectedOptions[0];
  if (!option || option.disabled || list.children.length >= 50) return;
  const li = document.createElement("li"), input = document.createElement("input"), button = document.createElement("button");
  input.type = "hidden"; input.name = "book"; input.value = option.value;
  button.type = "button"; button.textContent = "Quitar";
  button.onclick = () => {li.remove(); option.disabled = false; submit.disabled = !list.children.length;};
  li.append(option.text,input,button); list.append(li); option.disabled = true; submit.disabled = false;
  select.selectedIndex = [...select.options].findIndex(item => !item.disabled);
};