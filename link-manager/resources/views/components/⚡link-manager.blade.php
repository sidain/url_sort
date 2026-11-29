<?php

use App\Models\Link;
use Livewire\Component;

new class extends Component
{   
    public function render()
    {
        return $this->view([
            'links' => Link::query()->orderBy('id')->limit(100)->get(),
        ]);
    }

};
?>

<div>
    {{-- Walk as if you are kissing the Earth with your feet. - Thich Nhat Hanh --}}

    <p> Links ({{ $links->count() }}) shown, max 100</p>

    <ul>
        @forelse ($links as $link)
            <li>
                <strong>
                    {{ $link->title ?? 'Untitled' }} <br />
                    [ {{ $link->category ?? 'unknown' }} | {{ $link->status ?? 'pending' }} ] <br />
                     {{ $link->url }}
                </strong>
            </li>

            @empty
                <li>No links found</li>
        @endforelse
    </ul>
</div>