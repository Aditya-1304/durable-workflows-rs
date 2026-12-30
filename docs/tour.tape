Output tour.gif
Output tour.mp4

Require shop
Require durablegres
Require bat

Set Shell bash
Set FontFamily "JetBrains Mono"
Set FontSize 28
Set Width 1600
Set Height 940
Set Padding 30
Set Margin 26
Set MarginFill "#89b4fa"
Set BorderRadius 12
Set WindowBar Colorful
Set Theme "Catppuccin Mocha"
Set TypingSpeed 28ms
Set Framerate 30

Hide
Sleep 300ms
Type "PS1='\[\e[1;32m\]❯\[\e[0m\] '; clear"
Enter
Sleep 300ms
Show

Type "# a workflow is a normal async Rust function"
Enter
Type "bat -p order.rs"
Enter
Sleep 5s

Hide
Sleep 300ms
Type "clear"
Enter
Sleep 200ms
Show
Type "# place an order, then kill -9 the worker halfway"
Enter
Type "ID=$(shop order piano --approval)"
Enter
Sleep 600ms
Type "shop worker & sleep 3; kill -9 $!; wait"
Sleep 300ms
Enter
Wait+Screen@15s /Killed/
Sleep 1800ms

Hide
Sleep 300ms
Type "clear"
Enter
Sleep 200ms
Show
Type "# a new worker continues, then waits for a person"
Enter
Type "shop worker > worker.log & durablegres show $ID --watch"
Sleep 300ms
Enter
Wait+Screen@30s /WAITING/
Sleep 4s
Ctrl+C
Sleep 300ms

Hide
Sleep 300ms
Type "clear"
Enter
Sleep 200ms
Show
Type "# waiting holds no worker, it can take days. Approve it:"
Enter
Type "durablegres signal $ID approval true"
Enter
Sleep 700ms
Type "durablegres show $ID --watch"
Enter
Wait+Screen@30s /SUCCESS/
Sleep 3500ms

Hide
Sleep 300ms
Type "kill %1; wait; clear"
Enter
Sleep 800ms
Show
Type "# now 5000 orders, and kill -9 every worker halfway"
Enter
Type "shop order book --count 5000"
Enter
Wait+Screen@30s /orders placed/
Sleep 300ms
Type "for i in 1 2 3 4; do shop worker --fast & done; sleep 2; kill -9 $(jobs -p); sleep 1"
Sleep 300ms
Enter
Wait+Screen@20s /Killed/
Sleep 2500ms

Hide
Sleep 300ms
Type "clear"
Enter
Sleep 200ms
Show
Type "# start 4 new workers and count the payments"
Enter
Type "for i in 1 2 3 4; do shop worker --fast > /dev/null & done; shop report book"
Sleep 300ms
Enter
Wait+Screen@60s /payments taken/
Sleep 1500ms
Type "# some charge requests repeated, but no card was charged twice"
Enter
Sleep 4500ms

Hide
Sleep 300ms
Type "kill $(jobs -p); wait; clear"
Enter
Sleep 1s
Show
Type "# durablegres: crash-safe workflows for Rust, on Postgres alone"
Enter
Type "cargo add durablegres"
Sleep 3s
