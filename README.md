# streams

Ленивые цепочки для стандартных итераторов Go 1.27+.

```go
emails := streams.From(slices.Values(users)).
	Filter(User.IsActive).
	Map(User.Email).
	Take(10)

for email := range emails {
	fmt.Println(email)
}
```

Как только первый пользователь проходит `Filter`, `Map` передаёт его адрес в тело цикла. Источник продолжает обход после обработки адреса. `Take(10)` останавливает обход после десятого адреса, а `break` позволяет остановиться раньше. Если нужен срез, вызови `emails.Collect()`.

## Параллельные этапы

```go
emails := streams.From(slices.Values(users)).
	Pipeline().
	Filter(User.IsActive).
	Async().
	Map(User.Email).
	Take(10)

for email := range emails.Seq(ctx) {
	fmt.Println(email)
}
```

Каждый `.Async()` добавляет горутину на время обхода. Здесь фильтр может искать следующего пользователя, пока `Map` обрабатывает предыдущего. Порядок значений сохраняется. Если `Map` занят, фильтр ждёт на передаче следующего совпадения. Чтобы `Map` работал одновременно с телом цикла, добавь `.Async()` после `Map`.

`Buffer(n)` ставит такую же границу с очередью на `n` значений. Например, `.Filter(User.IsActive).Buffer(16).Map(User.Email)` позволяет фильтру подготовить следующих пользователей, пока `Map` вычисляет адрес. `Buffer(0)` эквивалентен `Async()`.

`Batch(n)` лениво собирает последовательные элементы в отдельные срезы по `n` значений и выдаёт последнюю неполную пачку в конце входа. Размер должен быть положительным. Цепочка `.Batch(32).Async().FlatMap(slices.Values)` передаёт пачки через канал и затем снова выдаёт отдельные значения.

`ParallelMap(n, f)` запускает до `n` одновременных вызовов `f` и выдаёт результаты в исходном порядке. Воркеры берут задачи из общей очереди. Лимит `2*n` включает задачи в очереди, активные вызовы и готовые результаты. Место освобождается, когда потребитель заканчивает обработку результата. Например, `.Filter(isActive).ParallelMap(4, loadProfile)` обрабатывает до четырёх пользователей одновременно. `ParallelMap(1, f)` работает как `Map(f)`. Функция `f` должна поддерживать конкурентные вызовы.

`ParallelMapContext(n, f)` передаёт в `f` контекст этапа. Например, `.ParallelMapContext(4, loadProfile).Take(1)` отменяет контекст оставшихся вызовов после первого результата. `loadProfile` может передать этот контекст в HTTP-запрос или другую операцию, поддерживающую отмену.

`ParallelMapUnordered(n, f)` выдаёт результаты по мере поступления от воркеров. Например, `.ParallelMapUnordered(4, loadProfile).Take(1)` выбирает первый готовый результат. При выходе из обхода пайплайн дожидается уже запущенных вызовов `f`.

`ParallelMapUnorderedContext(n, f)` выдаёт результаты по мере готовности и передаёт в `f` контекст этапа. В цепочке `.ParallelMapUnorderedContext(4, loadProfile).Take(1)` первый готовый результат останавливает этап, а его контекст отменяется до ожидания остальных вызовов.

`break`, ранняя остановка через `Take` и отмена `ctx` останавливают предыдущие этапы. Внутренний `Take` останавливает свой вход, и последующие операции получают уже принятые значения. При выходе из обхода `Seq(ctx)` дожидается завершения горутин. Отмена проверяется между элементами. Блокирующий источник подключай через `streams.FromContext(func(ctx context.Context) iter.Seq[T] { … })` и передавай этот `ctx` в операцию чтения. Уже вызванные функции должны вернуть управление.

Этапы могут читать и менять общие данные одновременно. Если источник переиспользует память, скопируй значение до `Batch` или асинхронного этапа. Например, `slices.Clone(scanner.Bytes())` отделяет токен от буфера следующего `Scan()`.

Два пайплайна можно соединить через `left.Chain(right)` или сопоставить попарно через `streams.ZipPipeline(left, right)`. Результат тоже можно продолжить через `.Async()`.

## Ошибки преобразования

`TryMap` выдаёт `Result[T]` с полями `Value` и `Err` для каждого вызова. Чтобы обработать весь вход, обойди `Seq(ctx)` и проверь `Err` у каждого результата.

```go
parsed := streams.From(slices.Values(lines)).Pipeline().TryMap(strconv.Atoi)
numbers, err := streams.TryCollect(ctx, parsed)
```

`TryCollect` возвращает успешный префикс и первую ошибку, полученную при обходе. Для `[]string{"1", "bad", "2"}` он возвращает `[1]` и ошибку разбора `"bad"`. При внешней отмене обхода он возвращает собранные значения и `ctx.Err()`.

## Источники и операции

Для среза `users []User`, словаря `byID map[UserID]User` и дерева с методом `All() iter.Seq[User]`:

```go
streams.From(slices.Values(users)) // Stream[User]
streams.From(maps.Values(byID))    // Stream[User]
streams.From(maps.Keys(byID))      // Stream[UserID]
streams.From2(maps.All(byID))      // Stream[Entry[UserID, User]]
streams.From(tree.All())           // Stream[User]
```

Если `Team.Members` возвращает `iter.Seq[User]`, а `lookupUser` — `(User, bool)`, цепочки выглядят так:

```go
members := streams.From(slices.Values(teams)).FlatMap(Team.Members)
active := members.Filter(User.IsActive)

admin, ok := active.Find(User.IsAdmin)
hasAdmin := active.Any(User.IsAdmin)
allVerified := active.All(User.IsVerified)
count := active.Count()
page := active.Skip(20).Take(10).Collect()

emails := streams.From(slices.Values(ids)).FilterMap(lookupUser).Map(User.Email).Collect()
cents := streams.From(slices.Values(orders)).Fold(0, func(sum int, o Order) int {
	return sum + o.Cents
})
```

```go
byTeam := streams.From(slices.Values(users)).
	Filter(User.IsActive).
	DistinctBy(User.ID).
	SortedBy(User.Name).
	GroupBy(User.TeamID) // map[TeamID][]User
```

`DistinctBy` оставляет первого активного пользователя с каждым ID. `SortedBy` при обходе читает весь поток и сортирует по возрастанию, сохраняя порядок при равных именах. `GroupBy` сохраняет этот порядок внутри каждой команды.

```go
paid := streams.From(slices.Values(orders)).Filter(Order.IsPaid)
cheapest, ok := paid.MinBy(Order.Amount)
largest, ok := paid.MaxBy(Order.Amount)
counts := paid.CountBy(Order.CustomerID)
local, international := paid.Partition(Order.IsDomestic)
err := paid.TryForEach(sendReceipt)

ids := primary.Chain(backup).DistinctBy(User.ID).Map(User.ID).Collect()
body := lines.SkipWhile(isHeader).TakeWhile(isBody).Collect()
pairs := streams.Zip(names, scores).Take(10).Collect() // []streams.Entry[string, int]
```

`MinBy` и `MaxBy` за один проход возвращают первую запись с экстремальным ключом. Для пустого потока `ok == false`. `TryForEach` останавливает обход и возвращает первую ошибку из `sendReceipt`.
