use Mojo::Base -strict;

BEGIN { $ENV{MOJO_REACTOR} = 'Mojo::Reactor::Poll' }

use Test::More;

plan skip_all => 'set TEST_ONLINE to enable this test' unless $ENV{TEST_ONLINE};

use Minion;
use POSIX ();

# A job with a lax dependency may start once its parent has failed for good, but not while the parent still has
# attempts left. Failing a job with attempts left is two separate statements in Minion::Backend::Pg ("failed" first,
# then back to "inactive"), and both subtests check that no worker can dequeue the lax child between them.

# Isolate tests
require Mojo::Pg;
my $pg = Mojo::Pg->new($ENV{TEST_ONLINE});
$pg->db->query('DROP SCHEMA IF EXISTS minion_lax_race_test CASCADE');
$pg->db->query('CREATE SCHEMA minion_lax_race_test');
my $minion = Minion->new(Pg => $ENV{TEST_ONLINE});
$minion->backend->pg->search_path(['minion_lax_race_test']);
$minion->add_task(parent => sub { die "Parent failed\n" });
$minion->add_task(child  => sub { });

# Deterministic: the backoff callback runs exactly between the two statements, so a second worker tries to dequeue the
# child from there
subtest 'Lax child is not dequeued between failure and automatic retry' => sub {
  my $parent = $minion->enqueue(parent => [] => {attempts => 2});
  my $child  = $minion->enqueue(child  => [] => {parents => [$parent], lax => 1});
  my $worker = $minion->worker->register;
  my $other  = $minion->worker->register;

  ok my $job = $worker->dequeue(0, {id => $parent}), 'parent dequeued';
  ok !$other->dequeue(0, {id => $child}), 'child is blocked while parent is active';

  my $backoff = $minion->backoff;
  my ($seen, $early);
  $minion->backoff(sub {
    $seen  = $minion->job($parent)->info->{state};
    $early = $other->dequeue(0, {id => $child});
    return $backoff->(@_);
  });
  ok $job->fail('First attempt failed'), 'parent failed';
  $minion->backoff($backoff);
  diag qq{Parent state visible to other workers before the retry: "$seen"};

  ok !$early, 'child was not dequeued before the parent was retried';
  my $info = $minion->job($parent)->info;
  is $info->{state},    'inactive', 'parent is waiting to be retried';
  is $info->{retries},  1,          'parent has been retried once';
  is $info->{attempts}, 1,          'parent has one attempt left';
  is $minion->job($child)->info->{state}, 'inactive', 'child is still waiting';
  ok !$other->dequeue(0, {id => $child}), 'child is blocked while parent waits for its retry';

  $_->unregister for $worker, $other;
};

# Natural: no hooks, separate worker processes with their own connections poll for children, while this process keeps
# failing parents that have one attempt left. A child can only be dequeued in the gap between the two statements, so
# this cannot fail without the race, but it can pass by luck if no worker happens to poll at the right moment
subtest 'Lax children are not dequeued by concurrent workers' => sub {
  my $iterations = $ENV{TEST_RACE_ITERATIONS} // 300;
  my $pollers    = $ENV{TEST_RACE_WORKERS}    // 4;

  my @pids;
  for (1 .. $pollers) {
    die "Can't fork: $!" unless defined(my $pid = fork);
    if (!$pid) {
      my $stop;
      local $SIG{TERM} = sub { $stop++ };
      my $worker = $minion->worker->register;
      until ($stop) {
        next unless my $job = $worker->dequeue(0, {queues => ['race_children']});
        $job->finish('Started by concurrent worker');
      }
      $worker->unregister;
      POSIX::_exit(0);
    }
    push @pids, $pid;
  }

  my $worker = $minion->worker->register;
  my %parents;
  for (1 .. $iterations) {
    my $parent = $minion->enqueue(parent => [] => {attempts => 2, queue => 'race_parents'});
    my $child  = $minion->enqueue(child => [] => {parents => [$parent], lax => 1, queue => 'race_children'});
    $worker->dequeue(0, {id => $parent, queues => ['race_parents']})->fail('First attempt failed');
    $parents{$child} = $parent;
  }
  $worker->unregister;

  kill 'TERM', @pids;
  waitpid $_, 0 for @pids;

  my @early = grep { $minion->job($_)->info->{state} ne 'inactive' } sort { $a <=> $b } keys %parents;
  my @pending
    = grep { my $info = $minion->job($parents{$_})->info; $info->{state} eq 'inactive' && $info->{attempts} == 1 } @early;
  is scalar @pending, scalar @early, 'every parent of a started child was still waiting for its retry';
  is scalar @early,   0,             "no lax child started in $iterations iterations"
    or diag scalar(@early) . " of $iterations children started while their parent had an attempt left";
};

# Clean up once we are done
$pg->db->query('DROP SCHEMA minion_lax_race_test CASCADE');

done_testing();
