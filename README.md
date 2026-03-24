# Пул потоков

## Архитектура решения

### Общая структура
Пул потоков состоит из трех ключевых компонентов: воркеров(Worker), фабрики потоков(ThreadFactory) и очередей(BlockingDeque на каждый Worker). Для логирования всех основных событий используется стандартный Logger Java.

### Распределение задач (Round Robin)
В реализации используется механизм распределения задач между несколькими очередями по принципу Round Robin. Каждый рабочий поток привязан к своей очереди, что минимизирует конкуренцию за доступ к очередям. При поступлении новой задачи выбирается следующая по кругу очередь, и задача помещается в нее.

**Преимущества:**
- Отсутствие блокировок при выборе очереди (атомарный счетчик)
- Равномерное распределение нагрузки между потоками
- Предсказуемое поведение

**Особенности**
- В дополнительно к Round Robin, в пуле реализован механизм "Work stealing"

### Work stealing
Каждый воркер имеет свою двунаправленную очередь. Если своя собственная очередь не пуста, воркер достает из нее задачу по принципу LIFO. Это обеспечивает локальность данных и эффективность кэша. При отсутствии задач в своей очереди воркер пытается "украсть" задачу из очереди другого воркера по принципу FIFO.

**Особенности:**
- Использование двунаправленной очереди позволяет "не мешать" связанному с ней воркером получать свои задачи.
- Механизм кражи предотвращает возможный deadlock воркера, при работе пула потока со связанными задачами. Пример: в очереди потока оказалась задача, выполнение которой ожидает воркер. 
- В общем случае выступает дополнительным инструментом балансировки.
### Политика отказа
Политика отказа позволяет выбрать вариант поведения пула потоков при переполнении очередей.

| Реализованная политика | Поведение                                                    |
|------------------------|--------------------------------------------------------------|
| ```ABORT```            | Генерирует исключение                                        |
| ```CALLER_RUNS```      | Задача выполняется в текущем потоке                          |
| ```DISCARD```          | Задача игнорируется                                          |
| ```DISCARD_OLDEST```   | Удаляется самая старая задача из очереди и добавляется новая |

## Сравнение производительности
- Процессор: 13th Gen Intel(R) Core(TM) i7-13700K   3.40 GHz
- Оперативная память: 32Гб DDR5
### Сравнение пула потоков с последовательным выполнением задач
Тестовая задача: подсчет количества простых чисел в интервале [a, b]. Интервал замера разделяется на 100 задач.
```
Value range: 10 000; Task count: 100
Test case             Avg Time         Max Time         Min Time         Std Dev         
Sequential          : 0,21 ms        ; 0,72 ms        ; 0,10 ms        ; 0,18 ms
Small pool          : 0,74 ms (x0,28); 2,61 ms (x0,28); 0,24 ms (x0,42); 0,65 ms
Medium pool         : 0,27 ms (x0,79); 0,41 ms (x1,76); 0,22 ms (x0,46); 0,06 ms
Large pool          : 0,26 ms (x0,80); 0,39 ms (x1,88); 0,18 ms (x0,55); 0,07 ms
Aggressive pool     : 0,40 ms (x0,53); 2,03 ms (x0,36); 0,18 ms (x0,56); 0,55 ms

Value range: 50 000; Task count: 100
Test case             Avg Time         Max Time         Min Time         Std Dev         
Sequential          : 0,68 ms        ; 0,70 ms        ; 0,68 ms        ; 0,01 ms
Small pool          : 0,26 ms (x2,66); 0,44 ms (x1,57); 0,21 ms (x3,20); 0,07 ms
Medium pool         : 0,25 ms (x2,69); 0,39 ms (x1,80); 0,20 ms (x3,44); 0,07 ms
Large pool          : 0,25 ms (x2,78); 0,34 ms (x2,07); 0,19 ms (x3,55); 0,05 ms
Aggressive pool     : 0,22 ms (x3,15); 0,35 ms (x1,98); 0,18 ms (x3,75); 0,05 ms

Value range: 100 000; Task count: 100
Test case             Avg Time         Max Time         Min Time         Std Dev         
Sequential          : 1,83 ms        ; 2,51 ms        ; 1,74 ms        ; 0,23 ms
Small pool          : 0,67 ms (x2,72); 1,04 ms (x2,42); 0,49 ms (x3,55); 0,16 ms
Medium pool         : 0,46 ms (x3,99); 0,59 ms (x4,26); 0,41 ms (x4,26); 0,05 ms
Large pool          : 0,30 ms (x6,10); 0,46 ms (x5,45); 0,25 ms (x6,97); 0,07 ms
Aggressive pool     : 0,29 ms (x6,40); 0,57 ms (x4,39); 0,23 ms (x7,43); 0,10 ms

Value range: 500 000; Task count: 100
Test case             Avg Time         Max Time         Min Time         Std Dev         
Sequential          : 15,64 ms        ; 16,30 ms        ; 15,43 ms        ; 0,24 ms
Small pool          : 5,12 ms (x3,05); 8,50 ms (x1,92); 3,95 ms (x3,91); 1,72 ms
Medium pool         : 3,13 ms (x5,00); 5,19 ms (x3,14); 2,11 ms (x7,31); 0,93 ms
Large pool          : 2,01 ms (x7,80); 2,60 ms (x6,27); 1,80 ms (x8,56); 0,21 ms
Aggressive pool     : 1,75 ms (x8,93); 1,97 ms (x8,27); 1,68 ms (x9,19); 0,08 ms

Value range: 1 000 000; Task count: 100
Test case             Avg Time         Max Time         Min Time         Std Dev         
Sequential          : 40,42 ms        ; 40,91 ms        ; 40,10 ms        ; 0,28 ms
Small pool          : 16,73 ms (x2,42); 20,74 ms (x1,97); 13,73 ms (x2,92); 3,01 ms
Medium pool         : 9,93 ms (x4,07); 11,26 ms (x3,63); 7,02 ms (x5,71); 1,45 ms
Large pool          : 5,54 ms (x7,30); 7,14 ms (x5,73); 4,89 ms (x8,20); 0,72 ms
Aggressive pool     : 4,58 ms (x8,83); 6,00 ms (x6,82); 3,86 ms (x10,40); 0,54 ms
```
### Сравнение пула с ThreadPoolExecutor
```
Value range: 10 000; Task count: 100
Test case                      Avg Time         Max Time         Min Time         Std Dev         
Standard Small pool           : 0,20 ms        ; 0,49 ms        ; 0,11 ms        ; 0,14 ms
Small pool                    : 0,20 ms (x1,01); 0,35 ms (x1,43); 0,15 ms (x0,76); 0,07 ms
Standard Medium pool          : 0,14 ms        ; 0,58 ms        ; 0,07 ms        ; 0,15 ms
Medium pool                   : 0,17 ms (x0,82); 0,32 ms (x1,84); 0,14 ms (x0,48); 0,05 ms
Standard Large pool           : 0,14 ms        ; 0,74 ms        ; 0,07 ms        ; 0,20 ms
Large pool                    : 0,17 ms (x0,82); 0,26 ms (x2,84); 0,15 ms (x0,46); 0,03 ms
Standard Aggressive pool      : 0,19 ms        ; 1,20 ms        ; 0,07 ms        ; 0,34 ms
Aggressive pool               : 0,16 ms (x1,17); 0,18 ms (x6,64); 0,15 ms (x0,43); 0,01 ms

Value range: 50 000; Task count: 100
Test case                      Avg Time         Max Time         Min Time         Std Dev         
Standard Small pool           : 0,43 ms        ; 0,63 ms        ; 0,40 ms        ; 0,07 ms
Small pool                    : 0,23 ms (x1,84); 0,37 ms (x1,69); 0,21 ms (x1,91); 0,05 ms
Standard Medium pool          : 0,26 ms        ; 0,56 ms        ; 0,21 ms        ; 0,10 ms
Medium pool                   : 0,24 ms (x1,09); 0,58 ms (x0,96); 0,19 ms (x1,13); 0,12 ms
Standard Large pool           : 0,22 ms        ; 0,79 ms        ; 0,15 ms        ; 0,19 ms
Large pool                    : 0,22 ms (x1,00); 0,50 ms (x1,59); 0,16 ms (x0,91); 0,10 ms
Standard Aggressive pool      : 0,25 ms        ; 1,36 ms        ; 0,12 ms        ; 0,37 ms
Aggressive pool               : 0,21 ms (x1,21); 0,39 ms (x3,48); 0,15 ms (x0,82); 0,08 ms

Value range: 100 000; Task count: 100
Test case                      Avg Time         Max Time         Min Time         Std Dev         
Standard Small pool           : 0,97 ms        ; 1,15 ms        ; 0,92 ms        ; 0,07 ms
Small pool                    : 0,62 ms (x1,57); 0,76 ms (x1,51); 0,47 ms (x1,94); 0,10 ms
Standard Medium pool          : 0,50 ms        ; 0,70 ms        ; 0,46 ms        ; 0,07 ms
Medium pool                   : 0,35 ms (x1,41); 0,53 ms (x1,32); 0,25 ms (x1,86); 0,09 ms
Standard Large pool           : 0,29 ms        ; 0,45 ms        ; 0,25 ms        ; 0,06 ms
Large pool                    : 0,25 ms (x1,14); 0,37 ms (x1,22); 0,22 ms (x1,13); 0,05 ms
Standard Aggressive pool      : 0,24 ms        ; 0,62 ms        ; 0,19 ms        ; 0,13 ms
Aggressive pool               : 0,22 ms (x1,11); 0,31 ms (x1,99); 0,17 ms (x1,12); 0,04 ms

Value range: 500 000; Task count: 100
Test case                      Avg Time         Max Time         Min Time         Std Dev         
Standard Small pool           : 7,81 ms        ; 7,90 ms        ; 7,76 ms        ; 0,04 ms
Small pool                    : 4,73 ms (x1,65); 7,82 ms (x1,01); 3,96 ms (x1,96); 1,20 ms
Standard Medium pool          : 4,15 ms        ; 5,08 ms        ; 3,94 ms        ; 0,38 ms
Medium pool                   : 2,93 ms (x1,42); 4,14 ms (x1,23); 2,11 ms (x1,87); 0,64 ms
Standard Large pool           : 2,27 ms        ; 2,79 ms        ; 2,04 ms        ; 0,23 ms
Large pool                    : 2,02 ms (x1,13); 2,66 ms (x1,05); 1,73 ms (x1,18); 0,24 ms
Standard Aggressive pool      : 1,66 ms        ; 2,14 ms        ; 1,42 ms        ; 0,21 ms
Aggressive pool               : 1,67 ms (x1,00); 1,79 ms (x1,20); 1,61 ms (x0,89); 0,06 ms

Value range: 1 000 000; Task count: 100
Test case                      Avg Time         Max Time         Min Time         Std Dev         
Standard Small pool           : 20,30 ms        ; 20,48 ms        ; 20,21 ms        ; 0,09 ms
Small pool                    : 14,52 ms (x1,40); 24,42 ms (x0,84); 10,22 ms (x1,98); 5,11 ms
Standard Medium pool          : 10,91 ms        ; 13,34 ms        ; 10,27 ms        ; 0,86 ms
Medium pool                   : 7,26 ms (x1,50); 10,30 ms (x1,30); 5,29 ms (x1,94); 2,03 ms
Standard Large pool           : 5,78 ms        ; 6,67 ms        ; 5,28 ms        ; 0,49 ms
Large pool                    : 5,79 ms (x1,00); 7,16 ms (x0,93); 5,06 ms (x1,04); 0,73 ms
Standard Aggressive pool      : 4,08 ms        ; 4,67 ms        ; 3,70 ms        ; 0,33 ms
Aggressive pool               : 4,45 ms (x0,92); 4,84 ms (x0,97); 4,09 ms (x0,90); 0,23 ms
```
### Анализ результатов замеров
Исходя из полученных результатов можно сделать вывод, что разработанный пул потоков способен показывать сопоставимый со стандартным пулом уровень производительности.

## Влияние параметров
- ```corePoolSize``` - количество потоков, которое постоянно существует во время работы пула. Увеличение параметра с определенного момента перестает гарантировать ускорение работы.
- ```maxPoolsize``` - максимальное количество потоков. Ограничивает разрастание пула. Выбор значения зависит от обрабатываемых задач. Увеличение параметра может сильно повлиять на количество используемой памяти. 
- ```keepAliveTime``` и ```timeUnit``` - время жизни дополнительных потоков в период "простоя" и единица измерения времени. Чем меньше параметр, тем чаще будут пересоздаваться дополнительные потоки.
- ```queueSize``` - размер очереди задач. Чем меньше параметр, тем выше шанс переполнения очереди, тем самым вызова политики отказа. Увеличение параметра - увеличение используемой памяти.
- ```minSpareThreads``` - гарантируемое минимальное количество свободных потоков. Определяет какое максимальное количество потоков стоит добавить в текущий момент. Чем выше значение параметра, тем больше потоков создается при полной нагрузке на существующие потоки.

## Структура проекта
- В `Main` представлена демонстрационная программа
- В пакете `CustomThreadPool` находится реализация пула потоков
- В пакете `PrimeTask` - код простой самостоятельной задачи для демонстрации и замеров. В качестве задачи: подсчет простых чисел в диапазоне
- В пакете `Tests` - код замеров производительности разных конфигураций, сравнение со стандартным пулом и другие тесты.
