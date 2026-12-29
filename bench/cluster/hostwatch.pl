#!/usr/bin/env perl
# Name the containers that run on the benchmark CPUs and their SMT siblings.
# Runs on the host as an ordinary user, started by queue.sh for each Job. The
# benchmark container cannot see other pods' processes, so this is the only
# place that can say who the interference was.
#
# Every 250 ms it reads utime+stime of each thread and charges the increase to
# the CPU the thread last ran on. A thread that migrated inside the interval is
# charged to one CPU, and a process that came and went is not seen. The
# difference from /proc/stat is printed as "unattributed".
#
# usage: hostwatch.pl <result dir> <job name>
#        hostwatch.pl --now <seconds>      print a table for the next N seconds
use strict;
use warnings;
use IO::Handle;
use Time::HiRes qw(time sleep);

my ($lo, $hi) = split /-/, ($ENV{BENCH_CPUS} // '8-15');
my $kubectl = $ENV{KUBECTL} // 'kubectl';
my $hz = 100;
my %set;
$set{$_} = 'bench'   for $lo .. $hi;
$set{$_} = 'sibling' for $lo + 16 .. $hi + 16;

my ($dir, $job, $limit);
if (($ARGV[0] // '') eq '--now') { $limit = $ARGV[1] // 10 }
else {
    ($dir, $job) = @ARGV;
    die "usage: hostwatch.pl <result dir> <job> | --now <seconds>\n" unless $job;
}

my (%pod, $podread);
$podread = 0;
sub refresh_pods {
    return if time - $podread < 20;
    $podread = time;
    my $path = '{range .items[*]}{.metadata.uid}{" "}{.metadata.namespace}/{.metadata.name}{"\n"}{end}';
    open my $p, '-|', $kubectl, 'get', 'pods', '-A', '-o', "jsonpath=$path" or return;
    while (<$p>) { my ($uid, $name) = split; $pod{$uid} = $name if $name }
    close $p;
}

# Which pod is the benchmark itself.
sub is_self { my $w = shift; return $job ? $w =~ m{^bench/\Q$job\E-} : $w =~ m{^bench/scarlet-profile-} }

my %owner;    # pid -> name
sub owner {
    my $pid = shift;
    return $owner{$pid} if exists $owner{$pid};
    open my $f, '<', "/proc/$pid/cgroup" or return 'gone';
    my $cg = <$f> // '';
    close $f;
    chomp $cg;
    $cg =~ s/^0:://;
    my $name;
    if ($cg =~ /pod([0-9a-f]{8}_[0-9a-f_]+)\.slice/) {
        (my $uid = $1) =~ tr/_/-/;
        refresh_pods() unless $pod{$uid};
        # An unknown pod is looked up again later instead of being cached.
        return "pod/$uid" unless $pod{$uid};
        $name = $pod{$uid};
    }
    elsif ($cg eq '/') { $name = 'kernel' }
    elsif ($cg =~ m{([^/]+\.(?:service|scope))}) { $name = "host/$1" }
    else { $name = "host$cg" }
    return $owner{$pid} = $name;
}

sub cpu_total {
    my %busy = (bench => 0, sibling => 0);
    open my $f, '<', '/proc/stat' or die;
    while (<$f>) {
        next unless /^cpu(\d+) (.*)/ && $set{$1};
        my $s = $set{$1};
        my @v = split ' ', $2;
        $busy{$s} += $v[0] + $v[1] + $v[2] + $v[5] + $v[6] + $v[7];
    }
    return \%busy;
}

my (%ticks, %whole);
sub scan {
    my ($sum, $comm, $first) = @_;
    my %seen;
    opendir my $d, '/proc' or die;
    my @pids = grep { /^\d+$/ } readdir $d;
    closedir $d;
    for my $pid (@pids) {
        opendir my $t, "/proc/$pid/task" or next;
        my @tids = grep { /^\d+$/ } readdir $t;
        closedir $t;
        my $live = 0;
        for my $tid (@tids) {
            open my $f, '<', "/proc/$pid/task/$tid/stat" or next;
            my $line = <$f>;
            close $f;
            next unless defined $line && $line =~ /^\d+ \((.*)\) (.*)/s;
            my ($name, @f) = ($1, split ' ', $2);
            my $now = $f[11] + $f[12];
            $seen{$tid} = 1;
            my $was = $ticks{$tid};
            $ticks{$tid} = $now;
            $was = $first ? $now : 0 unless defined $was;
            next if $now <= $was;
            $live += $now - $was;
            my $s = $set{ $f[36] } or next;
            my $who = owner($pid);
            $sum->{$s}{$who} += $now - $was;
            $comm->{$s}{$who}{$name} += $now - $was;
        }
        # The benchmark starts short-lived threads for each query. They are
        # gone before the next reading, and the process total still has them.
        # It is pinned, so the CPUs they ran on are known.
        next unless is_self(owner($pid));
        open my $f, '<', "/proc/$pid/stat" or next;
        my $line = <$f>;
        close $f;
        next unless defined $line && $line =~ /^\d+ \(.*\) (.*)/s;
        my @f = split ' ', $1;
        my $now = $f[11] + $f[12];
        my $was = $whole{$pid};
        $whole{$pid} = $now;
        my $gone = defined $was ? $now - $was - $live : 0;
        $sum->{bench}{ owner($pid) } += $gone if $gone > 0;
        $comm->{bench}{ owner($pid) }{'(exited)'} += $gone if $gone > 0;
    }
    delete $ticks{$_} for grep { !$seen{$_} } keys %ticks;
    # A pid can be reused, and a cgroup name is only worth caching briefly.
    %owner = () if rand() < 0.02;
}

refresh_pods();
my ($out, @rows);
if ($dir) {
    mkdir $dir;
    open $out, '>', "$dir/host-cpu.tsv" or die "$dir: $!";
    $out->autoflush(1);
    print $out "epoch\tcpus\tcores\tcontainer\ttop_thread\n";
}

my $started = time;
scan({}, {}, 1);
my ($mark, $total) = (time, cpu_total());
my (%sum, %comm);
my $checked = time;
while (1) {
    sleep 0.25;
    scan(\%sum, \%comm, 0);
    my $now = time;
    if ($now - $mark >= 1) {
        my $next = cpu_total();
        my $span = $now - $mark;
        for my $s (qw(bench sibling)) {
            my $all = ($next->{$s} - $total->{$s}) / $hz / $span;
            my $named = 0;
            for my $who (sort { $sum{$s}{$b} <=> $sum{$s}{$a} } keys %{ $sum{$s} || {} }) {
                my $cores = $sum{$s}{$who} / $hz / $span;
                $named += $cores;
                my $c = $comm{$s}{$who};
                my ($top) = sort { $c->{$b} <=> $c->{$a} } keys %$c;
                push @rows, [$now, $s, $cores, $who, $top, $span];
                (my $t = $top) =~ s/\s+/_/g;
                printf $out "%d\t%s\t%.3f\t%s\t%s\n", $now, $s, $cores, $who, $t if $out && $cores >= 0.01;
            }
            push @rows, [$now, $s, $all - $named, 'unattributed', '-', $span];
            printf $out "%d\t%s\t%.3f\tunattributed\t-\n", $now, $s, $all - $named if $out;
        }
        ($mark, $total) = ($now, $next);
        %sum = %comm = ();
    }
    if ($limit) { last if $now - $started >= $limit }
    else {
        last if -e "$dir/exit_code" && $now - $started > 2 && (stat "$dir/exit_code")[9] >= $started - 1;
        last if $now - $started > 22000;
        if ($now - $checked > 30) {
            $checked = $now;
            my $found = `$kubectl -n bench get job $job -o name 2>&1`;
            last if $found =~ /NotFound/;
        }
    }
}

sub table {
    my ($title, $from, $to) = @_;
    my (%sec, %cores, %peak, %top, $text);
    my %span = (bench => 0, sibling => 0);
    my (%last, %foreign);
    for my $r (@rows) {
        my ($at, $s, $c, $who, $comm, $w) = @$r;
        next if $at - $w < $from - 0.5 || $at > $to + 0.5;
        $span{$s} += $w if $who eq 'unattributed';
        $cores{$who}{$s} += $c * $w;
        $peak{$who}{$s} = $c if $c > ($peak{$who}{$s} // 0);
        $top{$who}{$comm} += $c * $w;
        $foreign{$s} += $c * $w unless is_self($who) || $who eq 'unattributed';
    }
    return '' unless $span{bench};
    $text = sprintf "### %s (%.0f s)\n\nForeign cores: %.2f on %d-%d, %.2f on %d-%d.\n\n", $title, $span{bench},
        ($foreign{bench} // 0) / $span{bench}, $lo, $hi, ($foreign{sibling} // 0) / $span{sibling}, $lo + 16, $hi + 16;
    $text .= "| container | cores $lo-$hi | peak | cores " . ($lo + 16) . '-' . ($hi + 16) . " | peak | busiest thread |\n| --- | ---: | ---: | ---: | ---: | --- |\n";
    my $n = 0;
    my $rank = sub { my $c = $cores{ $_[0] }; ($c->{bench} // 0) + ($c->{sibling} // 0) };
    for my $who (sort { $rank->($b) <=> $rank->($a) } keys %cores) {
        last if $n++ >= 12;
        my ($on, $sib) = map { ($cores{$who}{$_} // 0) / $span{$_} } qw(bench sibling);
        next if $on + $sib < 0.003 && $who ne 'unattributed';
        my ($c) = sort { $top{$who}{$b} <=> $top{$who}{$a} } keys %{ $top{$who} };
        $text .= sprintf "| %s | %.3f | %.2f | %.3f | %.2f | %s |\n", $who . (is_self($who) ? ' (benchmark)' : ''),
            $on, $peak{$who}{bench} // 0, $sib, $peak{$who}{sibling} // 0, $c;
    }
    return "$text\n";
}

my $report = "## CPU by container, seen from the host\n\n";
if ($dir && open my $w, '<', "$dir/windows.tsv") {
    while (<$w>) {
        chomp;
        my ($label, $from, $to) = split /\t/;
        $report .= table($label, $from, $to) if $to;
    }
}
else { $report .= table('all', 0, 9e15) }
if ($dir) {
    open my $f, '>', "$dir/.host-cpu.md" or die;
    print $f $report;
    close $f;
    rename "$dir/.host-cpu.md", "$dir/host-cpu.md";
}
else { print $report }
