# streams

Ленивые цепочки для стандартных итераторов и конвейеры на каналах для Go 1.27+.

```sh
go get github.com/dkoshenkov/streams/v2@v2.0.0
```

```go
import "github.com/dkoshenkov/streams/v2"
```

```go
emails := streams.FromSlice(users).
	Filter(User.IsActive).
	Map(User.Email).
	Take(10)

for email := range emails {
	fmt.Println(email)
}
```

Как только первый пользователь проходит `Filter`, `Map` передаёт его адрес в тело цикла. Источник продолжает обход после обработки адреса. `Take(10)` останавливает обход после десятого адреса, а `break` позволяет остановиться раньше. Если нужен срез, вызови `emails.Collect()`.

## Размер результата и выделение памяти

`Stream[T]` передаёт значение и `SizeHint`. Границы показывают, сколько элементов осталось **после текущего** при полном обходе. `Lower` — гарантированный минимум, `Upper` — максимум. Значение `Upper == -1` означает, что максимум неизвестен.

```go
s := streams.FromSlice([]int{10, 20, 30, 40}).
	Filter(func(v int) bool { return v%20 == 0 })

for v, hint := range s {
	fmt.Println(v, hint.Lower, hint.Upper)
}
// 20 0 2
// 40 0 0
```

`FromSlice` знает точный размер. `Map` сохраняет обе границы, `Filter` обнуляет минимум, `Take` ограничивает обе границы оставшимся лимитом. У `From`, `From2` и `FlatMap` длина неизвестна. После сортировки длина снова известна. При параллельной обработке с выдачей по готовности исходная позиция теряет смысл, поэтому `ParallelMapUnordered` с несколькими работниками передаёт неизвестный размер.

```go
emails := streams.FromSlice(users).Map(User.Email).Collect()
active := streams.FromSlice(users).Filter(User.IsActive).CollectUpper()
```

Оба метода делают один проход и возвращают `nil` для пустого потока. При первом значении `Collect()` резервирует место для него и гарантированного остатка. Эту стратегию использует и `CollectSortedBy`. Метод `CollectUpper()` выбирает верхнюю границу, если она известна на первом значении. Иначе он работает как `Collect()`.

Используй `CollectUpper()`, когда фильтр обычно пропускает большую часть входа и верхняя граница разумна. Если из миллиона записей проходит только первая, метод зарезервирует место для миллиона. Для редких совпадений подходит `Collect()`.

### Переход с v1.1.0

Замени путь импорта `github.com/dkoshenkov/streams` на `github.com/dkoshenkov/streams/v2` и выполни `go mod tidy`. Имя пакета `streams` осталось прежним.

Базовый тип `Stream[T]` изменился с `iter.Seq[T]` на `iter.Seq2[T, SizeHint]`. Цикл `for v := range s` и цепочки методов работают как раньше. Для функций, принимающих `iter.Seq[T]`, замени преобразование `iter.Seq[T](s)` на `s.Seq()`. Если `yield` имеет тип `func(T) bool`, замени `s(yield)` на `s.Seq()(yield)`. Для собственного источника с одним значением используй `streams.From(seq)`.

```go
var values iter.Seq[int] = s.Seq()
for v := range values {
	fmt.Println(v)
}
```

## Конвейеры на каналах

Канальный этап `streams.ChannelStage` — функция `func(in, out chan any)`. Можно менять число и тип значений, например пропускать пустые строки или выдавать несколько слов из одной строки.

```go
read := func(_, out chan any) {
	out <- "  Alice "
	out <- " Bob "
}
normalize := func(in, out chan any) {
	for v := range in {
		out <- strings.TrimSpace(v.(string))
	}
}
printNames := func(in, _ chan any) {
	for name := range in {
		fmt.Println(name)
	}
}

streams.NewParallelPipe().
	AddStage(read).
	AddStage(normalize).
	AddStage(printNames).
	Run()
```

Для последовательного запуска тех же функций замени `NewParallelPipe()` на `NewSequentialPipe()`.

| Конвейер | Когда работает следующий этап | Что хранится между этапами |
|---|---|---|
| `NewParallelPipe()` | Этапы работают одновременно. Пока печатается Alice, можно обрабатывать Bob | Канал без буфера. Отправитель ждёт, пока получатель заберёт значение |
| `NewSequentialPipe()` | Следующий этап стартует после полного завершения предыдущего | Весь промежуточный результат в памяти |

`AddStage` добавляет функцию в конец цепочки. Каждый `Run()` создаёт новые каналы и ждёт завершения всех этапов. Первый этап получает закрытый вход. Последний обычно сохраняет или выводит данные, его выход отбрасывается. Порядок отправки в каждом канале сохраняется. За совместимость типов соседних этапов отвечает автор функций.

Каналы закрывает библиотека. До возврата из функции заверши все операции с её каналами. Если этап вышел раньше, библиотека дочитает и отбросит остаток его входа. Для этого источник должен завершиться. При панике `Run` дожидается уже запущенных этапов и повторяет панику в вызывающей горутине. Для отмены через `context` или остановки бесконечного источника через `Take` используй `Pipeline[T]`.

Подробнее о закрытии каналов и досрочном выходе — [Go Concurrency Patterns](https://go.dev/blog/pipelines) и [Gist of Go: Pipelines](https://antonz.org/go-concurrency/pipelines/).

## Типизированный Pipeline

```go
emails := streams.FromSlice(users).
	Pipeline().
	Filter(User.IsActive).
	Async().
	Map(streams.Plain(User.Email)).
	Take(10)

for email := range emails.Seq(ctx) {
	fmt.Println(email)
}
```

В `Pipeline.Map` передавай функцию вида `func(context.Context, T) R` напрямую. Для функции без контекста используй `streams.Plain`, как в примере с `User.Email`. В обычном `Stream` по-прежнему достаточно `Map(User.Email)`.

Каждый `.Async()` добавляет горутину на время обхода. Здесь фильтр может искать следующего пользователя, пока `Map` обрабатывает предыдущего. Порядок значений сохраняется. Если `Map` занят, фильтр ждёт на передаче следующего совпадения. Чтобы `Map` работал одновременно с телом цикла, добавь `.Async()` после `Map`.

`Buffer(n)` ставит такую же границу с очередью на `n` значений. Например, `.Filter(User.IsActive).Buffer(16).Map(streams.Plain(User.Email))` позволяет фильтру подготовить следующих пользователей, пока `Map` вычисляет адрес. `Buffer(0)` эквивалентен `Async()`.

`Batch(n)` лениво собирает последовательные элементы в отдельные срезы по `n` значений и выдаёт последнюю неполную пачку в конце входа. Размер должен быть положительным. Цепочка `.Batch(32).Async().FlatMap(slices.Values)` передаёт пачки через канал и затем снова выдаёт отдельные значения.

`ParallelMap(n, f)` запускает до `n` одновременных вызовов `f` и выдаёт результаты в исходном порядке. Воркеры берут задачи из общей очереди. Лимит `2*n` включает задачи в очереди, активные вызовы и готовые результаты. Место освобождается, когда потребитель заканчивает обработку результата. Например, `.Filter(isActive).ParallelMap(4, loadProfile)` обрабатывает до четырёх пользователей одновременно. `ParallelMap(1, f)` работает как `Map(streams.Plain(f))`. Функция `f` должна поддерживать конкурентные вызовы.

`ParallelMapContext(n, f)` передаёт в `f` контекст этапа. Например, `.ParallelMapContext(4, loadProfile).Take(1)` отменяет контекст оставшихся вызовов после первого результата. `loadProfile` может передать этот контекст в HTTP-запрос или другую операцию, поддерживающую отмену.

`ParallelMapUnordered(n, f)` выдаёт результаты по мере поступления от воркеров. Например, `.ParallelMapUnordered(4, loadProfile).Take(1)` выбирает первый готовый результат. При выходе из обхода пайплайн дожидается уже запущенных вызовов `f`.

`ParallelMapUnorderedContext(n, f)` выдаёт результаты по мере готовности и передаёт в `f` контекст этапа. В цепочке `.ParallelMapUnorderedContext(4, loadProfile).Take(1)` первый готовый результат останавливает этап, а его контекст отменяется до ожидания остальных вызовов.

`break`, ранняя остановка через `Take` и отмена `ctx` останавливают предыдущие этапы. Внутренний `Take` останавливает свой вход, и последующие операции получают уже принятые значения. При выходе из обхода `Seq(ctx)` дожидается завершения горутин. Отмена проверяется между элементами. Блокирующий источник подключай через `streams.FromContext(func(ctx context.Context) iter.Seq[T] { … })` и передавай этот `ctx` в операцию чтения. Уже вызванные функции должны вернуть управление.

Этапы могут читать и менять общие данные одновременно. Если источник переиспользует память, скопируй значение до `Batch`, `SortedBy` или асинхронного этапа. Например, `slices.Clone(scanner.Bytes())` отделяет токен от буфера следующего `Scan()`.

`Pipeline.SortedBy` читает весь вход, затем один раз вычисляет и сохраняет ключ каждого значения. Отмена останавливает вычисление следующих ключей и выдачу результатов. Если сортировка по готовым ключам уже началась, она завершится до возврата из обхода.

Два пайплайна можно соединить через `left.Chain(right)` или сопоставить попарно через `streams.ZipPipeline(left, right)`. Результат тоже можно продолжить через `.Async()`.

### Свои этапы

`Map` обрабатывает один элемент, а `AddStage` получает весь входной пайплайн и возвращает новый. Оба метода принимают функции с контекстом. Обычную функцию можно передать через `streams.Plain`. Go выводит тип результата из сигнатуры и проверяет совместимость соседних этапов.

```go
func activeEmails(in streams.Pipeline[User]) streams.Pipeline[string] {
	return in.Filter(User.IsActive).DistinctBy(User.ID).Map(streams.Plain(User.Email))
}
```

```go
emails := streams.FromSlice(ids).
	Pipeline().
	Map(loadUser).
	AddStage(streams.Plain(activeEmails)).
	Take(10).
	Seq(ctx).
	Collect() // []string
```

Здесь `loadUser(ctx context.Context, id int) User` вызывается последовательно без дополнительных горутин. Для четырёх одновременных вызовов используй `ParallelMapContext(4, loadUser)`.

### Контекст внутри этапа

`streams.Stage[In, Out]` — функция `func(context.Context, streams.Pipeline[In]) streams.Pipeline[Out]`. При каждом обходе `AddStage` вызывает её один раз, когда нужен результат этапа. Это относится и к функциям в `Plain`. Внутри этапа собери и верни цепочку, а `Collect()` вызывай в конце обхода.

```go
loadUsers := func(ctx context.Context, in streams.Pipeline[int]) streams.Pipeline[User] {
	slog.DebugContext(ctx, "Загрузка пользователей")
	return in.Map(loadUser)
}
loadCtx, stopLoad := context.WithTimeout(ctx, 5*time.Second)
defer stopLoad()

emails := streams.FromSlice(ids).
	Pipeline().
	AddStage(loadUsers, loadCtx).
	Async().
	AddStage(streams.Plain(activeEmails)).
	Take(10).
	Seq(ctx).
	Collect()
```

`AddStage(loadUsers)` наследует контекст обхода. Второй аргумент в `AddStage(loadUsers, loadCtx)` добавляет локальную отмену и дедлайн. Их учитывают и `loadUsers`, и вложенный `Map(loadUser)`. Для блокирующей операции внутри `loadUser` используй полученный ею контекст. Чтобы переиспользовать этап с локальным ограничением, сохрани `stage := streams.WithContext(loadCtx, loadUsers)` и передавай его в `AddStage(stage)`.

- `stopLoad()` останавливает загрузку и её вход. Следующие этапы могут обработать уже принятые значения, включая очередь последующего `Buffer`. Если дальше есть `Chain`, он перейдёт к следующему источнику.
- Отмена `ctx` останавливает весь обход. Контексты могут быть независимыми. Действует более ранний дедлайн, а значения `Value` берутся из контекста обхода.
- `Take` и `break` останавливают предыдущие этапы даже через `Async` и `Buffer`. Оба внешних контекста остаются нетронутыми.

Таймаут отсчитывается с момента вызова `context.WithTimeout`. При повторном обходе отменённый локальный контекст сразу завершит этап. Для нового таймаута создай новый контекст и заново оберни этап.

## Ошибки преобразования

`TryMap` выдаёт `Result[T]` с полями `Value` и `Err` для каждого вызова. Чтобы обработать весь вход, обойди `Seq(ctx)` и проверь `Err` у каждого результата.

```go
parsed := streams.FromSlice(lines).Pipeline().TryMap(strconv.Atoi)
numbers, err := streams.TryCollect(ctx, parsed)
```

`TryCollect` возвращает успешный префикс и первую ошибку, полученную при обходе. Для `[]string{"1", "bad", "2"}` он возвращает `[1]` и ошибку разбора `"bad"`. При внешней отмене обхода он возвращает собранные значения и `ctx.Err()`.

## Источники и операции

Для среза `users []User`, словаря `byID map[UserID]User` и дерева с методом `All() iter.Seq[User]`:

```go
streams.FromSlice(users)           // Stream[User]
streams.From(maps.Values(byID))    // Stream[User]
streams.From(maps.Keys(byID))      // Stream[UserID]
streams.From2(maps.All(byID))      // Stream[Entry[UserID, User]]
streams.From(tree.All())           // Stream[User]
```

`FromSlice(users)` обходит те же элементы, что и `From(slices.Values(users))`, и сообщает точный размер. Поток хранит срез без копирования. Если изменить элемент исходного массива до следующего обхода, поток увидит новое значение.

Если `Team.Members` возвращает `iter.Seq[User]`, а `lookupUser` — `(User, bool)`, цепочки выглядят так:

```go
members := streams.FromSlice(teams).FlatMap(Team.Members)
active := members.Filter(User.IsActive)

admin, ok := active.Find(User.IsAdmin)
hasAdmin := active.Any(User.IsAdmin)
allVerified := active.All(User.IsVerified)
count := active.Count()
page := active.Skip(20).Take(10).Collect()

emails := streams.FromSlice(ids).FilterMap(lookupUser).Map(User.Email).Collect()
cents := streams.FromSlice(orders).Fold(0, func(sum int, o Order) int {
	return sum + o.Cents
})
```

`Any` завершает обход при первом совпадении. Если совпадений нет или поток пуст, он возвращает `false`.

```go
byTeam := streams.FromSlice(users).
	Filter(User.IsActive).
	DistinctBy(User.ID).
	SortedBy(User.Name).
	GroupBy(User.TeamID) // map[TeamID][]User
```

`DistinctBy` оставляет первого активного пользователя с каждым ID. `SortedBy` при обходе читает весь поток и сортирует по возрастанию, сохраняя порядок при равных именах. `GroupBy` сохраняет этот порядок внутри каждой команды.

Если нужен готовый срез, используй `CollectSortedBy`. Метод вычисляет ключ один раз для каждого элемента в порядке обхода и сохраняет ключи в отдельном срезе. Это особенно полезно для дорогих вычислений. При равных ключах элементы сохраняют исходный порядок. Метод оставляет входной срез без изменений и возвращает `nil` для пустого потока.

```go
routes := streams.FromSlice(endpoints).
	Filter(eligible).
	CollectSortedBy(endpointIdentity)
```

```go
paid := streams.FromSlice(orders).Filter(Order.IsPaid)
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
